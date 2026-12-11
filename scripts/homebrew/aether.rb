class Aether < Formula
  desc "High-performance MQTT capture proxy with waterfall UI"
  homepage "https://github.com/Dmytro-Kopylov-personal/aether"
  license "MIT OR Apache-2.0"
  version "0.2.0"

  on_macos do
    if Hardware::CPU.arm?
      url "https://github.com/Dmytro-Kopylov-personal/aether/releases/download/v#{version}/aether-v#{version}-aarch64-apple-darwin.tar.gz"
      sha256 "" # replace after release: shasum -a 256 aether-v#{version}-aarch64-apple-darwin.tar.gz
    else
      url "https://github.com/Dmytro-Kopylov-personal/aether/releases/download/v#{version}/aether-v#{version}-x86_64-apple-darwin.tar.gz"
      sha256 "" # replace after release: shasum -a 256 aether-v#{version}-x86_64-apple-darwin.tar.gz
    end
  end

  on_linux do
    if Hardware::CPU.arm?
      url "https://github.com/Dmytro-Kopylov-personal/aether/releases/download/v#{version}/aether-v#{version}-aarch64-unknown-linux-gnu.tar.gz"
      sha256 "" # replace after release: sha256sum aether-v#{version}-aarch64-unknown-linux-gnu.tar.gz
    else
      url "https://github.com/Dmytro-Kopylov-personal/aether/releases/download/v#{version}/aether-v#{version}-x86_64-unknown-linux-gnu.tar.gz"
      sha256 "" # replace after release: sha256sum aether-v#{version}-x86_64-unknown-linux-gnu.tar.gz
    end
  end

  def install
    bin.install "aether"
    bin.install "aetherctl"
  end

  test do
    system "#{bin}/aether", "--help"
    system "#{bin}/aetherctl", "--help"
  end
end
