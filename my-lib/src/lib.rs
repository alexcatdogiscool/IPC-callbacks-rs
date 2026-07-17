use std::{io::{Write, Read}, os::unix::net::{UnixStream, UnixListener}};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use bitcode;
use std::path::Path;
pub use paste;




fn write_message(stream: &mut UnixStream, msg: &Message) -> std::io::Result<()> {
    let bytes = bitcode::serialize(msg).unwrap();
    let len = (bytes.len() as u32).to_be_bytes();
    stream.write_all(&len)?;
    stream.write_all(&bytes)?;
    Ok(())
}

fn read_message(stream: &mut UnixStream) -> std::io::Result<Message> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf)?;
    let len = u32::from_be_bytes(len_buf) as usize;

    let mut msg_buf = vec![0u8; len];
    stream.read_exact(&mut msg_buf)?;

    let msg = bitcode::deserialize(&msg_buf).expect("bad message");
    Ok(msg)
}

#[derive(Deserialize, Serialize, Debug)]
pub enum Message {
    Subscribe { event: String },
    Unsubscribe { event: String },
    Event { event: String, payload: Vec<u8> }
}

trait Callable: Send {
    fn call_with_bytes(&mut self, bytes: &[u8]);
}



pub struct Callback<F, A, R>
where
    F: Fn(A) -> R,
{
    function: Option<F>,
    args: Option<A>
}


impl<F, A, R> Callback<F, A, R>
where 
    F: Fn(A) -> R,
{
    pub fn new() -> Self {
        Callback { function: None, args: None }
    }

    pub fn with_function(mut self, function: F) -> Self {
        self.function = Some(function);
        return self
    }

    pub fn with_args(mut self, args: A) -> Self {
        self.args = Some(args);
        return self;
    }
}

impl<F, A, R> Callable for Callback<F, A, R>
where 
    F: Fn(A) -> R + std::marker::Send,
    A: for<'de> Deserialize<'de> + std::marker::Send,
{
    fn call_with_bytes(&mut self, bytes: &[u8]) {
        if let Some(f) = &self.function {
            let args: A = bitcode::deserialize(bytes).expect("bad payload");
            let _result = f(args);
        }
    }
}

pub struct Producer {
    usocket_path: Option<String>,
    stream: Option<UnixStream>,
    listener: Option<UnixListener>,
    clients: Vec<UnixStream>,
    subscriptions: HashMap<String, Vec<usize>>,
}

impl Producer {
    pub fn new() -> Self {
        Producer { usocket_path: None, stream: None, listener: None, clients: Vec::new(), subscriptions: HashMap::new() }
    }

    pub fn add_usocket_path(&mut self, pth: String) {
        self.usocket_path = Some(pth);
    }

    pub fn init_usocket(&mut self) {
        let path = self
        .usocket_path
        .as_ref()
        .expect("usocket_path not set");

        let _ = std::fs::remove_file(path);

        self.listener = Some(UnixListener::bind(path).expect("failed to bind to socket"));

    }

    pub fn accept_client(&mut self) -> std::io::Result<()> {
        let listener = self.listener.as_ref().expect("not listening");
        let (stream, _arrd) = listener.accept()?;
        self.clients.push(stream);
        Ok(())
    }

    pub fn emit<T: Serialize>(&mut self, event: &str, args: &T) {
        let payload = bitcode::serialize(args).unwrap();
        let msg = Message::Event { event: event.to_string(), payload };

        for client in &mut self.clients {
            let _ = write_message(client, &msg);
        }
    }
}

pub struct Consumer {
    usocket_path: Option<String>,
    stream: Option<UnixStream>,
    callbacks: HashMap<String, Box<dyn Callable>>,
}


impl Consumer {
    pub fn new() -> Self {
        Consumer {usocket_path: None,stream: None, callbacks: HashMap::new()}
    }

    pub fn run(&mut self) {
        loop {
            let stream = self.stream.as_mut().expect("not connected");
            match read_message(stream) {
                Ok(msg) => self.handle_incoming(msg),
                Err(e) => {
                    eprintln!("error: {e}");
                    break;
                }
            }
        }
    }

    pub fn add_usocket_path(&mut self, pth: String) {
        self.usocket_path = Some(pth);
    }

    pub fn init_usocket(&mut self) {
        let path = self
        .usocket_path
        .as_ref()
        .expect("usocket_path not set");

        self.stream = Some(UnixStream::connect(path).expect("Could no init unix stream"));
    }

    pub fn register<F, A, R>(&mut self, event: &str, function: F)
    where 
        F: Fn(A) -> R + 'static + std::marker::Send,
        A: for<'de> Deserialize<'de> + 'static + std::marker::Send,
        R: 'static,
    {
        let cb = Callback::new().with_function(function);
        self.callbacks.insert(event.to_string(), Box::new(cb));
        // send subscribe message to producer
        if let Some(stream) = &mut self.stream {
            let msg = Message::Subscribe { event: event.to_string() };
            let _ = write_message(stream, &msg);
            
        }
    }

    pub fn handle_incoming(&mut self, msg: Message) {
        if let Message::Event { event, payload } = msg {
            if let Some(cb) = self.callbacks.get_mut(&event) {
                cb.call_with_bytes(&payload);
            }
        }
    }
}






#[macro_export]
macro_rules! define_events {
    (
        $( $name:ident ( $( $field:ident : $ty:ty ),* $(,)? ) ),* $(,)?
    ) => {
        $crate::paste::paste! {
            $(
                #[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
                pub struct [<$name:camel Args>] {
                    $( pub $field: $ty ),*
                }
            )*

            pub trait ProducerEvents {
                $( fn $name(&mut self, $( $field: $ty ),* ); )*
            }

            impl ProducerEvents for $crate::Producer {
                $(
                    fn $name(&mut self, $( $field: $ty ),* ) {
                        let args = [<$name:camel Args>] { $( $field ),* };
                        self.emit(stringify!($name), &args);
                    }
                )*
            }

            pub trait ConsumerEvents {
                $(
                    fn [<on_ $name>]<F>(&mut self, f: F)
                    where F: Fn([<$name:camel Args>]) + 'static + std::marker::Send;
                )*
            }

            impl ConsumerEvents for $crate::Consumer {
                $(
                    fn [<on_ $name>]<F>(&mut self, f: F)
                    where F: Fn([<$name:camel Args>]) + 'static + std::marker::Send,
                    {
                        self.register(stringify!($name), f);
                    }
                )*
            }
        }
    };
}