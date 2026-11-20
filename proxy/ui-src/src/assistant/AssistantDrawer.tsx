import { useState } from "react";
import { Sparkles, Send, X, ChevronDown, CheckCircle, ArrowUpRight, Play, Square, Trash2 } from "lucide-react";
import ReactMarkdown from "react-markdown";
import remarkGfm from "remark-gfm";
import { cn } from "@/lib/utils";
import { Badge } from "@/components/ui/badge";
import { Bubble, BubbleContent } from "@/components/ui/bubble";
import { Button } from "@/components/ui/button";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuLabel,
  DropdownMenuRadioGroup,
  DropdownMenuRadioItem,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { InputGroup, InputGroupAddon, InputGroupButton, InputGroupTextarea } from "@/components/ui/input-group";
import { Marker, MarkerContent, MarkerIcon } from "@/components/ui/marker";
import { Message, MessageContent } from "@/components/ui/message";
import {
  MessageScroller,
  MessageScrollerContent,
  MessageScrollerItem,
  MessageScrollerProvider,
  MessageScrollerViewport,
} from "@/components/ui/message-scroller";
import { Spinner } from "@/components/ui/spinner";
import { useAssistant } from "./context";

// Friendly names for models the drawer knows. Any other model the server offers
// (e.g. its configured default) is listed under its id.
const MODEL_LABELS: Record<string, string> = {
  "us.anthropic.claude-sonnet-5-5": "Claude Sonnet 5.5",
  "us.anthropic.claude-opus-5-5": "Claude Opus 5.5",
  "us.anthropic.claude-haiku-4-5-20251001-v1:0": "Claude Haiku 4.5",
};

// Friendly name for a model id; an empty id is the server's default.
function modelLabel(id: string): string {
  return id ? (MODEL_LABELS[id] ?? id) : "Default model";
}

// The drawer keeps its own purple: it overrides the theme's primary and ring
// for itself and everything inside it, so the shadcn parts pick it up.
const PURPLE = "[--primary:var(--color-purple-800)] [--primary-foreground:white] [--ring:var(--color-purple-500)]";

// Closed state of the assistant: a slim strip on the right edge, where the
// drawer opens, so the button sits on the same side as the chat. It has its own
// width, so it never covers the page.
export function AssistantLauncher() {
  const { open, setOpen } = useAssistant();
  if (open) return null;
  return (
    <div className={cn(PURPLE, "flex w-10 shrink-0 flex-col items-center border-l border-purple-200 bg-purple-50 py-3")}>
      <Button
        size="icon-sm"
        onClick={() => setOpen(true)}
        title="AI Assistant"
        aria-label="AI Assistant"
      >
        <Sparkles />
      </Button>
    </div>
  );
}

// Global, page-aware AI assistant. Mounted once in App:
// a right-docked drawer that persists across route changes and reads/writes the
// active page through the PageBridge context.
export function AssistantDrawer() {
  const {
    open,
    setOpen,
    models,
    bedrockModel,
    setBedrockModel,
    chat,
    thinking,
    sendChat,
    clearChat,
    runJump,
    runChatAction,
  } = useAssistant();

  const [input, setInput] = useState("");
  const modelIds = Array.from(new Set([...models, ...Object.keys(MODEL_LABELS)]));

  if (!open) return null;

  function submit() {
    const text = input.trim();
    if (!text) return;
    sendChat(text);
    setInput("");
  }

  return (
    <aside className={cn(PURPLE, "flex h-full flex-col border-purple-200 bg-purple-50")}>
      <div className="flex shrink-0 items-center justify-between border-b bg-primary px-4 py-2.5 text-primary-foreground">
        <div className="flex items-center gap-2">
          <Sparkles className="h-4 w-4" />
          <span className="text-sm font-semibold">AI Assistant</span>
        </div>
        <div className="flex items-center gap-1">
          <Button
            variant="ghost"
            size="icon-sm"
            onClick={clearChat}
            disabled={thinking || chat.length <= 1}
            title="Clear conversation"
            aria-label="Clear conversation"
            className="hover:bg-primary-foreground/20 hover:text-primary-foreground"
          >
            <Trash2 />
          </Button>
          <Button
            variant="ghost"
            size="icon-sm"
            onClick={() => setOpen(false)}
            title="Close"
            aria-label="Close"
            className="hover:bg-primary-foreground/20 hover:text-primary-foreground"
          >
            <X />
          </Button>
        </div>
      </div>

      <MessageScrollerProvider>
        <MessageScroller className="flex-1">
          <MessageScrollerViewport>
            <MessageScrollerContent className="gap-3 px-4 py-3">
              {chat.map((m, i) => {
                const isUser = m.role === "user";
                return (
                  <MessageScrollerItem key={i}>
                    <Message align={isUser ? "end" : "start"} data-testid="chat-message" data-role={m.role}>
                      <MessageContent>
                        <Bubble
                          variant={isUser ? "default" : "outline"}
                          align={isUser ? "end" : "start"}
                          className={isUser ? "[--primary:var(--color-blue-600)]" : "*:data-[slot=bubble-content]:border-purple-200"}
                        >
                          <BubbleContent>
                            <div className="overflow-x-auto [&_p]:my-0 [&_p+p]:mt-2 [&_code]:rounded [&_code]:bg-muted [&_code]:px-1 [&_code]:py-0.5 [&_code]:font-mono [&_code]:text-[0.85em] [&_ul]:my-1 [&_ul]:list-disc [&_ul]:pl-4 [&_ol]:my-1 [&_ol]:list-decimal [&_ol]:pl-4 [&_a]:underline [&_table]:my-1 [&_table]:w-full [&_table]:border-collapse [&_table]:text-xs [&_th]:border [&_th]:bg-muted [&_th]:px-2 [&_th]:py-1 [&_th]:text-left [&_td]:border [&_td]:px-2 [&_td]:py-1">
                              <ReactMarkdown remarkPlugins={[remarkGfm]}>{m.text}</ReactMarkdown>
                            </div>
                            {m.applied && m.applied.length > 0 && (
                              <div className="mt-2 flex flex-wrap gap-1">
                                {m.applied.map((f) => (
                                  <Badge key={f} variant="secondary">
                                    <CheckCircle /> {f}
                                  </Badge>
                                ))}
                              </div>
                            )}
                            {m.jumps && m.jumps.length > 0 && (
                              <div className="mt-2 flex flex-wrap gap-1.5">
                                {m.jumps.map((j, ji) => (
                                  <Button key={ji} variant="outline" size="sm" onClick={() => runJump(j)}>
                                    <ArrowUpRight /> {j.label}
                                  </Button>
                                ))}
                              </div>
                            )}
                            {m.actions && m.actions.length > 0 && (
                              <div className="mt-2 flex flex-wrap gap-1.5">
                                {m.actions.map((a, ai) => {
                                  const disabled = a.kind === "page-action" && a.enabled === false;
                                  const Icon =
                                    a.kind === "graph-action"
                                      ? a.graphAction === "delete"
                                        ? Trash2
                                        : Square
                                      : Play;
                                  return (
                                    <Button
                                      key={ai}
                                      variant={a.destructive ? "destructive" : "outline"}
                                      size="sm"
                                      disabled={disabled}
                                      onClick={() => runChatAction(a)}
                                    >
                                      <Icon /> {a.label}
                                    </Button>
                                  );
                                })}
                              </div>
                            )}
                          </BubbleContent>
                        </Bubble>
                      </MessageContent>
                    </Message>
                  </MessageScrollerItem>
                );
              })}
              {thinking && (
                <MessageScrollerItem>
                  <Marker role="status">
                    <MarkerIcon>
                      <Spinner />
                    </MarkerIcon>
                    <MarkerContent>Thinking…</MarkerContent>
                  </Marker>
                </MessageScrollerItem>
              )}
            </MessageScrollerContent>
          </MessageScrollerViewport>
        </MessageScroller>
      </MessageScrollerProvider>

      <div className="shrink-0 border-t px-4 py-3">
        <InputGroup>
          <InputGroupTextarea
            aria-label="Message the assistant"
            placeholder='e.g. "get the page rank from all malware in my database"'
            value={input}
            rows={2}
            onChange={(e) => setInput(e.target.value)}
            onKeyDown={(e) => {
              // Enter sends; Shift+Enter adds a new line.
              if (e.key === "Enter" && !e.shiftKey) {
                e.preventDefault();
                submit();
              }
            }}
          />
          <InputGroupAddon align="block-end">
            <DropdownMenu>
              <DropdownMenuTrigger asChild>
                <InputGroupButton size="sm" title="Bedrock model" aria-label="Bedrock model">
                  {modelLabel(bedrockModel)}
                  <ChevronDown />
                </InputGroupButton>
              </DropdownMenuTrigger>
              <DropdownMenuContent align="start" className={PURPLE}>
                <DropdownMenuLabel>Bedrock model</DropdownMenuLabel>
                <DropdownMenuRadioGroup value={bedrockModel} onValueChange={setBedrockModel}>
                  {modelIds.map((id) => (
                    <DropdownMenuRadioItem key={id} value={id}>
                      {modelLabel(id)}
                    </DropdownMenuRadioItem>
                  ))}
                </DropdownMenuRadioGroup>
              </DropdownMenuContent>
            </DropdownMenu>
            <InputGroupButton variant="default" className="ml-auto" onClick={submit}>
              <Send /> Send
            </InputGroupButton>
          </InputGroupAddon>
        </InputGroup>
      </div>
    </aside>
  );
}
