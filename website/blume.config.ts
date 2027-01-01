import { routeByBrowserLanguage } from "@tai-kun/blume-integrations";
import { defineConfig } from "blume";

export default defineConfig({
  title: "ctxlock",
  description:
    "Go 向けの context 対応・FIFO 公平・ハンドル解放・再入検知付き同期プリミティブ",
  basePath: "/ctxlock",
  deployment: {
    base: "/ctxlock",
    site: "https://tai-kun.github.io",
  },
  github: {
    owner: "tai-kun",
    repo: "ctxlock",
  },
  i18n: {
    defaultLocale: "ja",
    hideDefaultLocalePrefix: true,
    parser: "dir",
    locales: [
      { code: "ja", label: "日本語" },
      { code: "en", label: "English" },
    ],
  },
  integrations: [routeByBrowserLanguage()],
});
