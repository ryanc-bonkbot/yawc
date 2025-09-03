use yawc::{
    compression::{Compressor, Decompressor},
    CompressionLevel,
};

fn main() {
    // Initialize tracing subscriber to see the compression metrics
    tracing_subscriber::fmt::init();

    println!("WebSocket Compression Metrics Example (with Tracing)");
    println!("====================================================");
    println!("This example demonstrates the compression-metrics feature using tracing.");
    println!(
        "Run with: cargo run --example compression_metrics_tracing --features compression-metrics,tracing"
    );
    println!();

    // Create compressor and decompressor
    let mut compressor = Compressor::new(CompressionLevel::new(6));
    let mut decompressor = Decompressor::new();

    // Test data with different characteristics
    let test_cases = vec![
        ("Short text", b"Hello, World!".as_slice()),
        ("Repetitive text", b"This is a test. This is a test. This is a test. This is a test.".as_slice()),
        ("Long repetitive text", 
         b"Lorem ipsum dolor sit amet, consectetur adipiscing elit. Lorem ipsum dolor sit amet, consectetur adipiscing elit. Lorem ipsum dolor sit amet, consectetur adipiscing elit. Lorem ipsum dolor sit amet, consectetur adipiscing elit.".as_slice()),
        ("JSON-like data",
         b"{\"name\":\"John\",\"age\":30,\"city\":\"New York\"}{\"name\":\"Jane\",\"age\":25,\"city\":\"Los Angeles\"}{\"name\":\"Bob\",\"age\":35,\"city\":\"Chicago\"}".as_slice()),
        ("Random bytes", &[0x42; 200]), // 200 bytes of the same value
    ];

    for (description, data) in test_cases {
        println!("Testing: {}", description);

        // Compress the data
        match compressor.compress(data) {
            Ok(compressed) => {
                println!("  Original size: {} bytes", data.len());
                println!("  Compressed size: {} bytes", compressed.len());
                println!(
                    "  Compression ratio: {:.1}%",
                    (compressed.len() as f64 / data.len() as f64) * 100.0
                );

                // Decompress to verify
                match decompressor.decompress(&compressed, true) {
                    Ok(Some(decompressed)) => {
                        if decompressed.as_ref() == data {
                            println!("  ✓ Decompression successful");
                        } else {
                            println!("  ✗ Decompression mismatch!");
                        }
                    }
                    Ok(None) => {
                        println!("  ⚠ Decompression incomplete");
                    }
                    Err(e) => {
                        println!("  ✗ Decompression failed: {}", e);
                    }
                }
            }
            Err(e) => {
                println!("  ✗ Compression failed: {}", e);
            }
        }
        println!();
    }

    println!("Note: When the compression-metrics feature is enabled with tracing, you should see");
    println!("detailed compression/decompression metrics logged above each test case using tracing spans.");
    println!();
    println!("To see the metrics, run with the compression-metrics and tracing features:");
    println!(
        "cargo run --example compression_metrics_tracing --features compression-metrics,tracing"
    );
    println!();
    println!("Compare with the standard logging version:");
    println!("RUST_LOG=info cargo run --example compression_metrics --features compression-metrics,logging");
}
