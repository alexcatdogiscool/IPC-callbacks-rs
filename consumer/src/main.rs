use std::{thread::sleep, time::Duration};
use my_lib::{self, Callback};

fn test_callback(num: i32) {
    println!("the callback worked with num: {}", num);
}

fn main() {
    
    let mut cons = my_lib::Consumer::new();
    cons.add_usocket_path("socket.sock".to_string());
    cons.init_usocket();


    cons.register("test_event", test_callback);

    cons.run();


}
