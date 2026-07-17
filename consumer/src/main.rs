use std::{thread::sleep, time::Duration};
use my_lib::{self, Callback};
use protocol::ConsumerEvents;




fn main() {
    
    let mut cons = my_lib::Consumer::new();
    cons.add_usocket_path("socket.sock".to_string());
    cons.init_usocket();

    cons.on_new_number(|args: protocol::NewNumberArgs| {
        println!("got new_number: {}", args.value);
    });

    cons.on_key_event(|args| {
        println!("got key_event: {}", args.code);
    });

    std::thread::spawn(move || {
        cons.run();
    });

    loop {
        
    }
    
    // rest of the program


}
