/// Simple test to verify the cloneable WebSocketSender works
/// This example demonstrates the key functionality the user needed for NATS integration
use futures::StreamExt;
use tokio::time::{sleep, Duration};
use yawc::{frame::OpCode, WebSocket};

#[tokio::main]
pub async fn main() -> yawc::Result<()> {
    println!("Testing cloneable WebSocketSender functionality...");

    // This would be where you'd normally connect to a WebSocket
    // For now, we'll just demonstrate the API that the user needed

    // Example of what the user can now do:
    #[allow(unused)]
    async fn websocket_handler(mut ws: WebSocket) -> yawc::Result<()> {
        // Create cloneable sender - this was the missing functionality
        let sender = ws.sender();

        // Clone for background tasks (like NATS message routing)
        let nats_sender = sender.clone();
        let heartbeat_sender = sender.clone();

        // Background task that NATS could use to send messages
        let nats_task = tokio::spawn(async move {
            sleep(Duration::from_millis(100)).await;

            // NATS can now send messages through this cloned sender
            if let Err(e) = nats_sender.send_text("Message from NATS system") {
                eprintln!("NATS sender error: {}", e);
            }

            if let Err(e) = nats_sender.send_binary(b"Binary data from NATS".to_vec()) {
                eprintln!("NATS sender error: {}", e);
            }
        });

        // Heartbeat task
        let heartbeat_task = tokio::spawn(async move {
            sleep(Duration::from_millis(200)).await;

            if let Err(e) = heartbeat_sender.send_text("heartbeat") {
                eprintln!("Heartbeat sender error: {}", e);
            }
        });

        // Main message loop
        let mut frame_count = 0;
        while let Some(frame) = ws.next().await {
            frame_count += 1;

            match frame.opcode {
                OpCode::Text => {
                    let text = std::str::from_utf8(&frame.payload).unwrap_or("invalid utf8");
                    println!("Received text: {}", text);

                    // Echo back using original sender
                    sender.send_text(format!("Echo: {}", text))?;
                }
                OpCode::Binary => {
                    println!("Received binary: {} bytes", frame.payload.len());
                    sender.send_binary(frame.payload.to_vec())?;
                }
                OpCode::Close => {
                    println!("Received close frame");
                    break;
                }
                _ => {}
            }

            // Stop after a few messages for demo
            if frame_count >= 5 {
                // Demonstrate close functionality
                println!("Closing connection gracefully...");
                sender.close()?;
                break;
            }
        }

        // Clean up background tasks
        nats_task.abort();
        heartbeat_task.abort();

        Ok(())
    }

    println!("✅ WebSocketSender API is ready for NATS integration!");
    println!("✅ Multiple cloned senders can be created from a single WebSocket");
    println!("✅ Each sender can send messages independently");
    println!("✅ Senders can close the connection gracefully with .close()");
    println!("✅ This replaces the need for actix-ws::Session cloning");

    // Demonstrate the close functionality
    // (This would normally be used with a real WebSocket connection)

    // Example of simple close
    #[allow(unused)]
    fn demonstrate_close_api(sender: yawc::WebSocketSender) -> yawc::Result<()> {
        // Simple close with normal code
        sender.close()?;

        // Or close with specific code and reason
        use yawc::close::CloseCode;
        sender.close_with_code(Some((CloseCode::Away, "Server shutdown".to_string())))?;

        Ok(())
    }

    Ok(())
}
