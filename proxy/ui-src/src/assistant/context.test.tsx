import type { ReactNode } from "react";
import { act, renderHook, waitFor } from "@testing-library/react";
import { MemoryRouter } from "react-router";
import { beforeEach, describe, expect, it, vi } from "vitest";

vi.mock("../api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../api")>();
  return {
    ...actual,
    assistantApi: { session: vi.fn(), message: vi.fn(), models: vi.fn() },
  };
});

import { ApiError, assistantApi } from "../api";
import { AssistantProvider, useAssistant } from "./context";

const wrapper = ({ children }: { children: ReactNode }) => (
  <MemoryRouter>
    <AssistantProvider>{children}</AssistantProvider>
  </MemoryRouter>
);

function lastText(chat: { text: string }[]) {
  return chat[chat.length - 1].text;
}

describe("assistant sendChat failures", () => {
  beforeEach(() => {
    vi.mocked(assistantApi.session).mockResolvedValue({ session_id: "s1" });
  });

  it("falls back to the offline mock only on a 503", async () => {
    vi.mocked(assistantApi.message).mockRejectedValue(
      new ApiError("AI assistant is unavailable: strands-agents is not installed.", 503),
    );
    const { result } = renderHook(() => useAssistant(), { wrapper });

    act(() => result.current.sendChat("hello"));

    await waitFor(() => expect(result.current.thinking).toBe(false));
    // The canned reply, not an error message.
    expect(lastText(result.current.chat)).toMatch(/^Got it\./);
  });

  it("shows other backend errors in the chat instead of the mock", async () => {
    vi.mocked(assistantApi.message).mockRejectedValue(
      new ApiError("Assistant failed: throttled", 502),
    );
    const { result } = renderHook(() => useAssistant(), { wrapper });

    act(() => result.current.sendChat("hello"));

    await waitFor(() => expect(result.current.thinking).toBe(false));
    expect(lastText(result.current.chat)).toBe(
      "Sorry, I couldn't complete that: Assistant failed: throttled",
    );
  });

  it("shows a failure to start a session (for example a network error)", async () => {
    vi.mocked(assistantApi.session).mockRejectedValue(new TypeError("Failed to fetch"));
    const { result } = renderHook(() => useAssistant(), { wrapper });

    act(() => result.current.sendChat("hello"));

    await waitFor(() => expect(result.current.thinking).toBe(false));
    expect(lastText(result.current.chat)).toContain("Failed to fetch");
    expect(assistantApi.message).not.toHaveBeenCalled();
  });
});

describe("assistant model selection", () => {
  it("does not ask the server for models until the drawer opens", () => {
    renderHook(() => useAssistant(), { wrapper });
    expect(assistantApi.models).not.toHaveBeenCalled();
  });

  it("selects the server's default on open and sends it with messages", async () => {
    vi.mocked(assistantApi.models).mockResolvedValue({
      models: ["us.example.server-default"],
      default: "us.example.server-default",
    });
    vi.mocked(assistantApi.session).mockResolvedValue({ session_id: "s1" });
    vi.mocked(assistantApi.message).mockResolvedValue({ text: "ok" } as never);
    const { result } = renderHook(() => useAssistant(), { wrapper });

    act(() => result.current.setOpen(true));
    await waitFor(() => expect(result.current.bedrockModel).toBe("us.example.server-default"));
    expect(result.current.models).toEqual(["us.example.server-default"]);

    act(() => result.current.sendChat("hi"));
    await waitFor(() => expect(assistantApi.message).toHaveBeenCalled());
    expect(vi.mocked(assistantApi.message).mock.calls[0][0].model).toBe(
      "us.example.server-default",
    );
  });

  it("keeps a model the user picked before the list arrived", async () => {
    vi.mocked(assistantApi.models).mockResolvedValue({
      models: ["us.example.server-default"],
      default: "us.example.server-default",
    });
    const { result } = renderHook(() => useAssistant(), { wrapper });

    act(() => {
      result.current.setBedrockModel("us.example.picked");
      result.current.setOpen(true);
    });

    await waitFor(() => expect(result.current.models.length).toBe(1));
    expect(result.current.bedrockModel).toBe("us.example.picked");
  });

  it("sends no model (server default) when the model list cannot be loaded", async () => {
    vi.mocked(assistantApi.models).mockRejectedValue(new Error("down"));
    vi.mocked(assistantApi.session).mockResolvedValue({ session_id: "s1" });
    vi.mocked(assistantApi.message).mockResolvedValue({ text: "ok" } as never);
    const { result } = renderHook(() => useAssistant(), { wrapper });

    act(() => result.current.setOpen(true));
    act(() => result.current.sendChat("hi"));

    await waitFor(() => expect(assistantApi.message).toHaveBeenCalled());
    expect(vi.mocked(assistantApi.message).mock.calls[0][0].model).toBeNull();
  });
});
