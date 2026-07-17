use my_lib;
use std::thread::sleep;
use std::time::Duration;


fn main() {
    
    let mut prod = my_lib::Producer::new();

    prod.add_usocket_path("socket.sock".to_string());
    prod.init_usocket();
    let _ = prod.accept_client();

    let mut i = 0;
    loop {
        prod.emit("test_event", &i);
        std::thread::sleep(Duration::from_secs(1));
        i += 1;
    }

    




}
