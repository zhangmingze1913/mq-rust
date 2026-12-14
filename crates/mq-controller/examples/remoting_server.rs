//! Minimal DLedger-compatible controller for client interoperability checks.
//! 用于 DLedger 客户端联调的最小 controller。

use std::sync::{Arc, Mutex};

use mq_controller::remoting::serve_remoting;
use mq_controller::service::ControllerService;

fn main() -> std::io::Result<()> {
    let listener = std::net::TcpListener::bind("127.0.0.1:41911")?;
    let service = Arc::new(Mutex::new(ControllerService::new()));
    {
        let mut service = service.lock().unwrap();
        let body = serde_json::json!({"cluster": "c", "broker": "n1"}).to_string();
        service.handle("POST", "/register", &body);
        let body = serde_json::json!({"cluster": "c", "broker": "n1", "epoch": 1}).to_string();
        service.handle("POST", "/elect", &body);
        let config = serde_json::json!({"peers": "n1@127.0.0.1:41911", "selfId": "n1"});
        service.update_config(&config);
    }
    eprintln!("controller remoting listening on 127.0.0.1:41911");
    serve_remoting(listener, service)
}
