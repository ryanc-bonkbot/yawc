const WebSocket = require('ws');

// Test compression with different types of data
async function testCompression() {
    const ws = new WebSocket('ws://127.0.0.1:3000/ws', {
        perMessageDeflate: true  // Enable compression on client side
    });
    
    ws.on('open', function open() {
        console.log('Connected to WebSocket server with compression enabled');
        
        // Test 1: Highly compressible text (lots of repetition)
        const compressibleText = 'Hello World! '.repeat(100);
        console.log(`\nSending compressible text (${compressibleText.length} chars):`);
        console.log('Content:', compressibleText.substring(0, 50) + '...');
        ws.send(compressibleText);
        
        setTimeout(() => {
            // Test 2: Random data (not very compressible)
            const randomText = Array.from({length: 1000}, () => 
                String.fromCharCode(Math.floor(Math.random() * 26) + 97)).join('');
            console.log(`\nSending random text (${randomText.length} chars):`);
            console.log('Content:', randomText.substring(0, 50) + '...');
            ws.send(randomText);
            
            setTimeout(() => {
                ws.close();
            }, 1000);
        }, 1000);
    });
    
    ws.on('message', function message(data) {
        console.log(`Received echo: ${data.length} chars`);
    });
    
    ws.on('close', function close() {
        console.log('Connection closed');
    });
    
    ws.on('error', function error(err) {
        console.error('WebSocket error:', err);
    });
}

testCompression();
