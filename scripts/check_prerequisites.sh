#!/bin/bash
# Check if all prerequisites are installed

set -e

echo "🔍 Checking Aether test prerequisites..."
echo ""

# Check Rust
echo -n "Checking Rust... "
if command -v rustc &> /dev/null; then
    RUST_VERSION=$(rustc --version)
    echo "✅ $RUST_VERSION"
else
    echo "❌ Rust not found"
    exit 1
fi

# Check Cargo
echo -n "Checking Cargo... "
if command -v cargo &> /dev/null; then
    CARGO_VERSION=$(cargo --version)
    echo "✅ $CARGO_VERSION"
else
    echo "❌ Cargo not found"
    exit 1
fi

# Check mosquitto
echo -n "Checking mosquitto... "
if command -v mosquitto &> /dev/null; then
    MOSQUITTO_VERSION=$(mosquitto -h 2>&1 | head -1 || echo "installed")
    echo "✅ $MOSQUITTO_VERSION"
else
    echo "⚠️  mosquitto not found (integration tests will fail)"
    echo "   Install with: brew install mosquitto (macOS) or apt-get install mosquitto (Linux)"
fi

# Check openssl
echo -n "Checking openssl... "
if command -v openssl &> /dev/null; then
    OPENSSL_VERSION=$(openssl version)
    echo "✅ $OPENSSL_VERSION"
else
    echo "⚠️  openssl not found (TLS tests will fail)"
    echo "   Install with: brew install openssl (macOS) or apt-get install openssl (Linux)"
fi

echo ""
echo "✅ Prerequisites check complete!"
echo ""
echo "You can now run:"
echo "  cargo test              # Run all tests"
echo "  cargo test --test '*'   # Run integration tests"
echo "  ./scripts/verify_tests.sh  # Verify all tests pass"
