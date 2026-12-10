import { describe, expect, test } from "bun:test";
import { markdownPath, wantsMarkdown } from "./markdown";

describe("markdownPath", () => {
  test("a page maps to its Markdown", () => expect(markdownPath("/guides/workers/")).toBe("/guides/workers.md"));
  test("the root maps to llms.txt", () => expect(markdownPath("/")).toBe("/llms.txt"));
  test("files and assets are not pages", () => {
    expect(markdownPath("/favicon.svg")).toBeUndefined();
    expect(markdownPath("/_astro/x/")).toBeUndefined();
  });
});

describe("wantsMarkdown", () => {
  test("Claude Code's header", () => expect(wantsMarkdown("text/markdown, text/html, */*")).toBe(true));
  test("markdown alone", () => expect(wantsMarkdown("text/markdown")).toBe(true));
  test("a browser", () =>
    expect(wantsMarkdown("text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")).toBe(false));
  test("html preferred by quality", () => expect(wantsMarkdown("text/markdown;q=0.5, text/html")).toBe(false));
  test("no header", () => expect(wantsMarkdown(null)).toBe(false));
});
