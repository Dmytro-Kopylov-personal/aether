#!/bin/bash
# Simple test verification script

set -e

echo "🧪 Running Aether test suite..."
echo ""

echo "📦 Building project..."
cargo build --release || {
    echo "❌ Build failed"
    exit 1
}

echo ""
echo "🔬 Running unit tests..."
cargo test --lib || {
    echo "❌ Unit tests failed"
    exit 1
}

echo ""
echo "🔗 Running integration tests..."
cargo test --test '*' || {
    echo "❌ Integration tests failed"
    exit 1
}

echo ""
echo "✅ All tests passed!"
echo ""
echo "Test summary:"
echo "  - Unit tests: ✅"
echo "  - Integration tests: ✅"
echo "  - Build: ✅"
