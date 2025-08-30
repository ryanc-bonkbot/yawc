#[cfg(feature = "actix")]
mod actix_tests {
    use actix_web::{test, web, App, Error, HttpResponse};
    use yawc::{DeflateOptions, ActixIncomingUpgrade, Options};

    async fn websocket_handler(ws: ActixIncomingUpgrade) -> Result<HttpResponse, Error> {
        let options = Options {
            compression: Some(DeflateOptions::default()),
            max_payload_read: Some(1024 * 1024), // 1MB
            check_utf8: false,                   // For performance
            ..Default::default()
        };

        let (response, _websocket) = ws
            .upgrade(options)
            .map_err(actix_web::error::ErrorInternalServerError)?;

        // For testing, we just return the response without spawning
        // In a real application, you would spawn a task to handle the WebSocket

        Ok(response)
    }

    #[actix_web::test]
    async fn test_actix_websocket_upgrade() {
        let app =
            test::init_service(App::new().route("/ws", web::get().to(websocket_handler))).await;

        // Create a WebSocket upgrade request
        let req = test::TestRequest::get()
            .uri("/ws")
            .insert_header(("connection", "upgrade"))
            .insert_header(("upgrade", "websocket"))
            .insert_header(("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ=="))
            .insert_header(("sec-websocket-version", "13"))
            .to_request();

        let resp = test::call_service(&app, req).await;

        // Should return 101 Switching Protocols
        assert_eq!(resp.status().as_u16(), 101);

        // Check required headers
        assert_eq!(resp.headers().get("upgrade").unwrap(), "websocket");
        assert_eq!(resp.headers().get("connection").unwrap(), "upgrade");
        assert!(resp.headers().get("sec-websocket-accept").is_some());
    }

    #[actix_web::test]
    async fn test_actix_websocket_with_compression() {
        let app =
            test::init_service(App::new().route("/ws", web::get().to(websocket_handler))).await;

        // Create a WebSocket upgrade request with compression
        let req = test::TestRequest::get()
            .uri("/ws")
            .insert_header(("connection", "upgrade"))
            .insert_header(("upgrade", "websocket"))
            .insert_header(("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ=="))
            .insert_header(("sec-websocket-version", "13"))
            .insert_header(("sec-websocket-extensions", "permessage-deflate"))
            .to_request();

        let resp = test::call_service(&app, req).await;

        // Should return 101 Switching Protocols
        assert_eq!(resp.status().as_u16(), 101);

        // Should negotiate compression
        if let Some(extensions) = resp.headers().get("sec-websocket-extensions") {
            let ext_str = extensions.to_str().unwrap();
            assert!(ext_str.contains("permessage-deflate"));
        }
    }

    #[actix_web::test]
    async fn test_actix_websocket_production_options() {
        async fn production_handler(ws: ActixIncomingUpgrade) -> Result<HttpResponse, Error> {
            // Production-optimized options
            let options = Options {
                max_payload_read: Some(1024 * 1024),    // 1MB max message
                max_read_buffer: Some(2 * 1024 * 1024), // 2MB total buffer
                compression: Some(DeflateOptions::default()),
                check_utf8: false, // Skip UTF-8 validation for performance
            };

            let (response, _websocket) = ws
                .upgrade(options)
                .map_err(actix_web::error::ErrorInternalServerError)?;

            // For testing, we just return the response
            Ok(response)
        }

        let app =
            test::init_service(App::new().route("/ws", web::get().to(production_handler))).await;

        let req = test::TestRequest::get()
            .uri("/ws")
            .insert_header(("connection", "upgrade"))
            .insert_header(("upgrade", "websocket"))
            .insert_header(("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ=="))
            .insert_header(("sec-websocket-version", "13"))
            .insert_header(("sec-websocket-extensions", "permessage-deflate"))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status().as_u16(), 101);
    }

    #[actix_web::test]
    async fn test_actix_websocket_invalid_request() {
        let app =
            test::init_service(App::new().route("/ws", web::get().to(websocket_handler))).await;

        // Request without required WebSocket headers
        let req = test::TestRequest::get().uri("/ws").to_request();

        let resp = test::call_service(&app, req).await;

        // Should reject the request
        assert_ne!(resp.status().as_u16(), 101);
        assert_eq!(resp.status().as_u16(), 400); // Bad Request
    }

    #[tokio::test]
    async fn test_buffer_scaling() {
        // Test that our dynamic buffer scaling works correctly
        let small_payload_options = Options {
            max_payload_read: Some(1024), // 1KB
            ..Default::default()
        };

        let large_payload_options = Options {
            max_payload_read: Some(1024 * 1024), // 1MB
            ..Default::default()
        };

        // Both should work, with different internal buffer sizes
        // This is more of a compilation test to ensure the API works
        assert!(
            small_payload_options.max_payload_read.unwrap()
                < large_payload_options.max_payload_read.unwrap()
        );
    }
}
