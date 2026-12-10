import { describe, expect, it } from "vite-plus/test";

import {
  canThreadSidebarOverlayChatMargin,
  THREAD_CHAT_CONTENT_MAX_WIDTH,
  THREAD_CHAT_CONTENT_MAX_WIDTH_WIDE,
  THREAD_SIDEBAR_DEFAULT_WIDTH,
} from "./threadSidebarWidth";

describe("canThreadSidebarOverlayChatMargin", () => {
  it("overlays the sidebar in unused chat margin on wide viewports", () => {
    expect(
      canThreadSidebarOverlayChatMargin(
        THREAD_SIDEBAR_DEFAULT_WIDTH,
        THREAD_CHAT_CONTENT_MAX_WIDTH + THREAD_SIDEBAR_DEFAULT_WIDTH * 2,
      ),
    ).toBe(true);
  });

  it("reserves sidebar space when it would overlap the chat column", () => {
    expect(
      canThreadSidebarOverlayChatMargin(
        THREAD_SIDEBAR_DEFAULT_WIDTH,
        THREAD_CHAT_CONTENT_MAX_WIDTH + THREAD_SIDEBAR_DEFAULT_WIDTH * 2 - 1,
      ),
    ).toBe(false);
  });

  it("respects wide chat width setting", () => {
    expect(
      canThreadSidebarOverlayChatMargin(
        THREAD_SIDEBAR_DEFAULT_WIDTH,
        THREAD_CHAT_CONTENT_MAX_WIDTH_WIDE + THREAD_SIDEBAR_DEFAULT_WIDTH * 2,
        "wide",
      ),
    ).toBe(true);
    expect(
      canThreadSidebarOverlayChatMargin(
        THREAD_SIDEBAR_DEFAULT_WIDTH,
        THREAD_CHAT_CONTENT_MAX_WIDTH_WIDE + THREAD_SIDEBAR_DEFAULT_WIDTH * 2 - 1,
        "wide",
      ),
    ).toBe(false);
  });

  it("disables overlay when chat width is full", () => {
    expect(canThreadSidebarOverlayChatMargin(THREAD_SIDEBAR_DEFAULT_WIDTH, 4000, "full")).toBe(
      false,
    );
  });
});
