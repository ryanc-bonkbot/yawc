#!/bin/bash

# WebSocket Compression Verification Script
# This script helps verify that compression is working by:
# 1. Testing with compressible and non-compressible data
# 2. Monitoring network traffic
# 3. Comparing payload sizes

echo "=== WebSocket Compression Verification ==="
echo ""

echo "1. Testing with a simple WebSocket client that shows raw frame sizes:"
echo ""

# Create a simple test script
cat << 'EOF' > ws_compression_test.js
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
EOF

echo "Created ws_compression_test.js - run with 'node ws_compression_test.js'"
echo ""

echo "2. To monitor network traffic and see actual frame sizes:"
echo "   - Open browser developer tools (F12)"
echo "   - Go to Network tab"
echo "   - Filter by 'WS' (WebSocket)"
echo "   - Connect and send messages"
echo "   - Click on the WebSocket connection to see frame details"
echo ""

echo "3. To test manually in browser:"
echo "   - Go to http://127.0.0.1:3000"
echo "   - Open developer console (F12)"
echo "   - Send both small and large messages"
echo "   - Look for compression indicators in server logs"
echo ""

echo "4. Server logs will show:"
echo "   - Frame payload lengths (after decompression)"
echo "   - Compression level configured"
echo "   - Frame processing details"
echo ""

echo "=== Expected Results with Compression ==="
echo "- Compressible messages should have smaller wire sizes than payload sizes"
echo "- Server logs will show decompressed payload sizes"  
echo "- Browser dev tools will show actual transmitted bytes"
echo "- Repetitive text should compress significantly (>50% reduction)"
echo ""
