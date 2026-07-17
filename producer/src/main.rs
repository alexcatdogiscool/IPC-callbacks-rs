use my_lib;
use std::thread::sleep;
use std::time::Duration;
use crossterm::{
    self, event::KeyCode,
    terminal::{disable_raw_mode, enable_raw_mode},
    cursor::MoveTo,
    execute,
    terminal::{self, Clear, ClearType},
    style::Print};
use std::io::{stdout, Write, Result};
use protocol::ProducerEvents;


fn redraw(buff: &Vec::<char>) -> std::io::Result<()> {
    let s: String = buff.iter().collect();
    execute!(
        stdout(),
        MoveTo(0,0),
        Clear(ClearType::CurrentLine),
        Print(&s),
    )?;
    stdout().flush()
}


fn main() {
    
    let mut prod = my_lib::Producer::new();

    prod.add_usocket_path("socket.sock".to_string());
    prod.init_usocket();
    let _ = prod.accept_client();

    enable_raw_mode().unwrap();

    let mut buff: Vec<char> = Vec::new();

    let mut running = true;

    while running {
        if crossterm::event::poll(Duration::from_millis(50)).unwrap() {
            if let Ok(crossterm::event::Event::Key(event)) = crossterm::event::read() {
                match event.code {
                    

                    KeyCode::Enter => {
                        if buff.len() == 0 {
                            continue;
                        }
                        let s: String = buff.iter().collect();
                        
                        
                        match s.parse::<i32>() {
                            Ok(num) => {
                                prod.new_number(num);
                                buff.clear();
                                continue;
                            }
                            _ => {}
                        }

                        for c in &buff {
                            let c2 = *c;
                            prod.key_event(c2.into());
                        }

                        buff.clear();
                        
                    }

                    KeyCode::Backspace => {
                        buff.pop();
                    }

                    KeyCode::Char(c) => {
                        buff.push(c);
                    }

                    KeyCode::Esc => {
                        running = false;
                    }

                    _ => {}

                }
                redraw(&buff);
            }
        }
    }

    disable_raw_mode().unwrap();

    




}
