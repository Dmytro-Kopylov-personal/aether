class Aether < Formula
  desc "High-performance MQTT capture proxy with waterfall UI"
  homepage "https://github.com/Dmytro-Kopylov-personal/aether"
  license "MIT OR Apache-2.0"
  version "0.2.0"

  on_macos do
    if Hardware::CPU.arm?
      url "https://github.com/Dmytro-Kopylov-personal/aether/releases/download/v#{version}/aether-v#{version}-aarch64-apple-darwin.tar.gz"
      sha256 "95d9c1335fa55095e8184d959d586f2b3486e9f7812223b89c7e88525f39c368"
    else
      url "https://github.com/Dmytro-Kopylov-personal/aether/releases/download/v#{version}/aether-v#{version}-x86_64-apple-darwin.tar.gz"
      sha256 "f9c08255cea709a9e20493b48b9d4a00fb1b31f69c925365bf531df19425d152"
    end
  end

  on_linux do
    if Hardware::CPU.arm?
      url "https://github.com/Dmytro-Kopylov-personal/aether/releases/download/v#{version}/aether-v#{version}-aarch64-unknown-linux-gnu.tar.gz"
      sha256 "c74f45e54c1ab98e61f84addd9db3e99a5525c842adfd064e16664827dee0d67"
    else
      url "https://github.com/Dmytro-Kopylov-personal/aether/releases/download/v#{version}/aether-v#{version}-x86_64-unknown-linux-gnu.tar.gz"
      sha256 "ad3138b74ce4fdbe9a72378b80438aaec7b2931ed34dd4144fce50aa5e747db2"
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
