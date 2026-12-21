import { defineConfig } from 'vitepress'
import { withMermaid } from 'vitepress-plugin-mermaid'

export default withMermaid(
  defineConfig({
    base: '/llts/',
    lang: 'zh-Hant',
    title: 'LLTS 架構規格書',
    description: '低延遲交易系統框架 — 架構規格與漸進式工程學習紀錄',
    cleanUrls: true,
    lastUpdated: true,

    head: [
      ['meta', { name: 'theme-color', content: '#0f766e' }],
      ['meta', { property: 'og:type', content: 'website' }],
      ['meta', { property: 'og:title', content: 'LLTS 架構規格書' }],
      [
        'meta',
        {
          property: 'og:description',
          content: '低延遲交易系統框架 — 架構規格、內部二進位協定、軟硬體協同與漸進式工程學習紀錄',
        },
      ],
    ],

    markdown: {
      lineNumbers: false,
      math: false,
    },

    themeConfig: {
      siteTitle: 'LLTS 架構規格書',
      nav: [
        { text: '首頁', link: '/' },
        {
          text: '系統架構',
          activeMatch: '/architecture/',
          items: [
            { text: '總體架構與四執行平面', link: '/architecture/overview' },
            { text: '多程序拓撲與崩潰隔離', link: '/architecture/process-lifecycle' },
            { text: '訂單閘道的送單與回報執行緒', link: '/architecture/gateway-callbacks' },
            { text: '節點策略程序與意圖環格式', link: '/architecture/node-strategies' },
          ],
        },
        {
          text: '核心規格',
          activeMatch: '/specs/',
          items: [
            { text: '內部通用二進位訊息格式', link: '/specs/canonical-protocol' },
            { text: '核心子系統、風控與 OMS', link: '/specs/core-modules' },
            { text: 'Core WAL 反壓與混合 Journaling', link: '/specs/journal-backpressure' },
            { text: '軟硬體整合 HAL 與 RTL', link: '/specs/hw-sw-codesign' },
          ],
        },
        {
          text: '使用者指南',
          items: [
            { text: '策略開發者指南', link: '/guide/strategy-dev' },
            { text: 'RD 使用者驗證紀錄', link: '/guide/rd-user-validation' },
          ],
        },
        {
          text: '實作路線',
          activeMatch: '/roadmap/',
          items: [
            { text: 'Phase 0–6 路線與量測尺規', link: '/roadmap/phases' },
            { text: '各階段實測報告索引', link: '/roadmap/reports' },
            { text: 'Phase 0 實作與 Apple M3 報告', link: '/roadmap/phase-0' },
            { text: 'Phase 1 實作與 Apple M3 報告', link: '/roadmap/phase-1' },
            { text: 'Phase 2 實作與 Apple M3 報告', link: '/roadmap/phase-2' },
            { text: 'Phase 3 實作與 Apple M3 報告', link: '/roadmap/phase-3' },
            { text: 'Phase 4 實作與 Apple M3 報告', link: '/roadmap/phase-4' },
            { text: 'Phase 5 實作與 Apple M3 報告', link: '/roadmap/phase-5' },
            { text: 'Phase 6 實作與 Apple M3 報告', link: '/roadmap/phase-6' },
            { text: '全專案總結', link: '/roadmap/summary' },
          ],
        },
      ],

      sidebar: [
        {
          text: '導覽',
          items: [{ text: '專案定位與架構總覽', link: '/' }],
        },
        {
          text: '一、系統架構設計',
          collapsed: false,
          items: [
            { text: '總體架構與四執行平面', link: '/architecture/overview' },
            { text: '多程序拓撲、生命週期與崩潰隔離', link: '/architecture/process-lifecycle' },
            { text: '訂單閘道的送單與回報執行緒', link: '/architecture/gateway-callbacks' },
            { text: '節點策略程序與意圖環格式', link: '/architecture/node-strategies' },
          ],
        },
        {
          text: '二、核心工程規格',
          collapsed: false,
          items: [
            { text: '內部通用二進位訊息格式規格', link: '/specs/canonical-protocol' },
            { text: '核心子系統、風控、OMS 與對帳', link: '/specs/core-modules' },
            { text: 'Core WAL 反壓、混合 Journaling 與重播', link: '/specs/journal-backpressure' },
            { text: '軟硬體整合 HAL 與 Verilator RTL', link: '/specs/hw-sw-codesign' },
          ],
        },
        {
          text: '使用者指南',
          collapsed: false,
          items: [
            { text: '策略開發者指南：撰寫、回測與驗證', link: '/guide/strategy-dev' },
            { text: 'RD 使用者驗證紀錄', link: '/guide/rd-user-validation' },
          ],
        },
        {
          text: '三、實作路線與驗證紀律',
          collapsed: false,
          items: [
            { text: 'Phase 0–6 學習路線、尺規與避坑指南', link: '/roadmap/phases' },
            { text: '各階段實測報告與學習紀錄', link: '/roadmap/reports' },
            { text: 'Phase 0 實作與 Apple M3 實測報告 ✅', link: '/roadmap/phase-0' },
            { text: 'Phase 1 最小交易閉環與實測報告 ✅', link: '/roadmap/phase-1' },
            { text: 'Phase 2 風控、控制面與崩潰對帳 ✅', link: '/roadmap/phase-2' },
            { text: 'Phase 3 多源、多策略、多閘道與 HA ✅', link: '/roadmap/phase-3' },
            { text: 'Phase 4 OS 調優與 Kernel Bypass ✅', link: '/roadmap/phase-4' },
            { text: 'Phase 5 軟硬體協同 HAL 與 Verilator RTL ✅', link: '/roadmap/phase-5' },
            { text: 'Phase 6 微結構回測與混沌工程 ✅', link: '/roadmap/phase-6' },
            { text: '全專案總結：架構、實測與限制', link: '/roadmap/summary' },
          ],
        },
      ],

      outline: {
        level: [2, 3],
        label: '本頁目錄',
      },

      search: {
        provider: 'local',
        options: {
          translations: {
            button: {
              buttonText: '搜尋文件',
              buttonAriaLabel: '搜尋文件',
            },
            modal: {
              noResultsText: '找不到符合條件的文件',
              resetButtonTitle: '清除搜尋條件',
              footer: {
                selectText: '選擇',
                navigateText: '切換',
                closeText: '關閉',
              },
            },
          },
        },
      },

      socialLinks: [{ icon: 'github', link: 'https://github.com/CyCTW/llts' }],

      docFooter: {
        prev: '上一章',
        next: '下一章',
      },

      darkModeSwitchLabel: '外觀主題',
      lightModeSwitchTitle: '切換為淺色模式',
      darkModeSwitchTitle: '切換為深色模式',
      sidebarMenuLabel: '章節目錄',
      returnToTopLabel: '回到頂部',
      lastUpdated: {
        text: '最後更新',
        formatOptions: {
          dateStyle: 'medium',
          timeStyle: 'short',
        },
      },

      footer: {
        message: 'Low-Latency Trading System Framework (LLTS) — 工程規格與學習文件',
        copyright: 'Copyright © CyCTW',
      },
    },

    mermaid: {
      theme: 'neutral',
      securityLevel: 'loose',
    },

    mermaidPlugin: {
      class: 'llts-mermaid',
    },

    vite: {
      optimizeDeps: {
        include: ['mermaid'],
      },
      ssr: {
        noExternal: ['mermaid', 'vitepress-plugin-mermaid'],
      },
    },
  })
)
