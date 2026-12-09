import type { NextConfig } from "next";

const config: NextConfig = {
  output: "standalone",
  poweredByHeader: false,
  // next dev не дописывает AGENTS.md: правила репозитория меняются только через PR
  agentRules: false,
};

export default config;
