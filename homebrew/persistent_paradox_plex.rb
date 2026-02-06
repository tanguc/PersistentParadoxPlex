# typed: false
# frozen_string_literal: true

class PersistentParadoxPlex < Formula
  desc "TCP load balancer that demultiplexes to gRPC upstream microservices"
  homepage "https://github.com/tanguc/PersistentParadoxPlex"
  version "0.1.0"
  license "MIT"

  on_macos do
    if Hardware::CPU.arm?
      url "https://github.com/tanguc/PersistentParadoxPlex/releases/download/v#{version}/persistent_paradox_plex-darwin-aarch64.tar.gz"
      sha256 "PLACEHOLDER_DARWIN_ARM64"
    else
      url "https://github.com/tanguc/PersistentParadoxPlex/releases/download/v#{version}/persistent_paradox_plex-darwin-x86_64.tar.gz"
      sha256 "PLACEHOLDER_DARWIN_X86_64"
    end
  end

  on_linux do
    if Hardware::CPU.arm?
      url "https://github.com/tanguc/PersistentParadoxPlex/releases/download/v#{version}/persistent_paradox_plex-linux-aarch64.tar.gz"
      sha256 "PLACEHOLDER_LINUX_ARM64"
    else
      url "https://github.com/tanguc/PersistentParadoxPlex/releases/download/v#{version}/persistent_paradox_plex-linux-x86_64.tar.gz"
      sha256 "PLACEHOLDER_LINUX_X86_64"
    end
  end

  def install
    bin.install "persistent_paradox_plex"
  end

  test do
    system "#{bin}/persistent_paradox_plex", "--version"
  end
end
