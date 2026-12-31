import { type ComponentProps, useState } from "react";
import { RefreshCw, Copy } from "lucide-react";
import { Button as ShadcnButton } from "@/components/ui/button";
import { Alert } from "@/components/ui/alert";
import { Card as ShadcnCard } from "@/components/ui/card";
import {
  Combobox,
  ComboboxContent,
  ComboboxEmpty,
  ComboboxInput,
  ComboboxItem,
  ComboboxList,
} from "@/components/ui/combobox";
import { Combobox as ComboboxPrimitive } from "@base-ui/react";
import { XIcon } from "lucide-react";
import { InputGroupAddon, InputGroupButton } from "@/components/ui/input-group";
import { Input } from "@/components/ui/input";
import { NativeSelect } from "@/components/ui/native-select";
import { Textarea } from "@/components/ui/textarea";
import { Progress } from "@/components/ui/progress";
import {
  Table as ShadcnTable,
  TableBody,
  TableCell as ShadcnTableCell,
  TableHead as ShadcnTableHead,
  TableHeader as ShadcnTableHeader,
  TableRow as ShadcnTableRow,
} from "@/components/ui/table";
import { cn } from "@/lib/utils";

// Wrappers over the shadcn components in ./ui/. Customize here, not in ./ui/,
// so `npx shadcn add <name> --overwrite` can apply upstream fixes.

const buttonVariant = {
  primary: "default",
  secondary: "outline",
  ghost: "ghost",
  link: "link",
  destructive: "destructive",
} as const;

export function Button({
  variant = "primary",
  size = "lg",
  ...props
}: ComponentProps<"button"> & {
  variant?: keyof typeof buttonVariant;
  size?: ComponentProps<typeof ShadcnButton>["size"];
  asChild?: boolean;
}) {
  // size "lg" (h-9) keeps the 36px height the pages were laid out for.
  return (
    <ShadcnButton
      variant={buttonVariant[variant]}
      size={size}
      {...props}
      className={cn(KEEP_DISABLED_TITLE, props.className)}
    />
  );
}

// shadcn's Button sets disabled:pointer-events-none, so a disabled button's
// `title` (why it is blocked, see util/blocked.ts) never shows on hover. A
// disabled button still fires no click, so taking hover events back is safe.
const KEEP_DISABLED_TITLE = "disabled:pointer-events-auto disabled:cursor-not-allowed";

// The color an icon button turns on hover, by what it does.
const iconTone = {
  default: "hover:text-foreground",
  primary: "hover:text-primary",
  destructive: "hover:text-destructive",
  // No shadcn role for these two; they match the old Stop and Start colors.
  warning: "hover:text-amber-600",
  success: "hover:text-green-600",
} as const;

// A small icon-only button: table row actions, close (x), remove. Muted until
// hovered, faded when disabled. Give it an aria-label or title.
export function IconButton({
  tone = "default",
  className,
  ...props
}: ComponentProps<"button"> & { tone?: keyof typeof iconTone }) {
  return (
    <ShadcnButton
      variant="ghost"
      size="icon-xs"
      className={cn(
        "text-muted-foreground disabled:opacity-30 [&_svg:not([class*='size-'])]:size-4",
        KEEP_DISABLED_TITLE,
        iconTone[tone],
        // No hover tint on a disabled button: it is not clickable.
        "disabled:hover:bg-transparent disabled:hover:text-muted-foreground",
        className,
      )}
      {...props}
    />
  );
}

// A full-width row that opens and closes a section below it (with a chevron).
export function SectionToggle({ className, ...props }: ComponentProps<"button">) {
  return (
    <ShadcnButton
      type="button"
      variant="ghost"
      className={cn(
        // aria-expanded: shadcn's ghost button fills gray while expanded (meant for
        // menus). A section toggle stays clear; only hover tints it.
        "h-auto w-full justify-start gap-2 rounded-none px-3 py-2 text-left text-sm font-medium aria-expanded:bg-transparent hover:aria-expanded:bg-muted",
        className,
      )}
      {...props}
    />
  );
}

// shadcn's NativeSelect: still a real <select>, so the Playwright tests keep
// driving it with selectOption(). It takes className on the wrapper, so the
// select's own size and edge are set through [&_select]: to keep the height and
// look the pages were laid out for.
export function Select({ className, ...props }: Omit<ComponentProps<"select">, "size">) {
  return (
    <NativeSelect
      className={cn(
        "w-full has-[select:disabled]:opacity-100",
        "[&_select]:h-auto [&_select]:rounded-md [&_select]:border-gray-300 [&_select]:bg-white [&_select]:py-2 [&_select]:pl-3 [&_select]:shadow-sm",
        "[&_select:disabled]:bg-gray-100 [&_select:disabled]:text-gray-500",
        className,
      )}
      {...props}
    />
  );
}

// The most options a SearchSelect draws at once. An account can have thousands
// of buckets; typing narrows the list, so only the first matches are drawn.
const SEARCH_SELECT_LIMIT = 100;
// shadcn's Input at the size the pages were laid out for (the height of the
// selects next to it, with their rounded edge and shadow).
// aria-invalid gives the red edge; disabled keeps the old gray fill, not a fade.
export function TextInput({ className, ...props }: ComponentProps<"input">) {
  return (
    <Input
      className={cn(
        "h-[38px] rounded-md bg-background px-3 py-2 shadow-sm md:text-sm",
        "disabled:bg-muted disabled:text-muted-foreground disabled:opacity-100",
        className,
      )}
      {...props}
    />
  );
}

// shadcn's Textarea with the pages' padding. field-sizing-fixed: shadcn grows
// the box with its content, which would ignore `rows`; the pages set a height.
export function TextArea({ className, ...props }: ComponentProps<"textarea">) {
  return (
    <Textarea
      className={cn("field-sizing-fixed min-h-0 rounded-md bg-background px-3 py-2 shadow-sm md:text-sm", className)}
      {...props}
    />
  );
}

// A select you can type into to filter, for long lists (databases, buckets).
// `value` is the page's own state: "" shows the placeholder, so a form reset
// clears it. Picking the clear (x) button sets it back to "".
// Pass `id` and label it with <label htmlFor={id}>.
export function SearchSelect({
  id,
  value,
  onValueChange,
  items,
  placeholder,
  disabled,
  className,
  emptyText = "No matches",
  ...aria
}: {
  id?: string;
  value: string;
  onValueChange: (value: string) => void;
  items: string[];
  placeholder?: string;
  disabled?: boolean;
  className?: string;
  emptyText?: string;
  "aria-invalid"?: boolean;
  "aria-describedby"?: string;
}) {
  return (
    <Combobox
      items={items}
      value={value || null}
      onValueChange={(next) => onValueChange((next as string | null) ?? "")}
      disabled={disabled}
      limit={SEARCH_SELECT_LIMIT}
    >
      <ComboboxInput
        id={id}
        placeholder={placeholder}
        disabled={disabled}
        // The height and edge the native selects next to it have.
        className={cn("h-[38px] w-full rounded-md border-gray-300 bg-white shadow-sm", className)}
        {...aria}
      >
        {/* shadcn's own clear button (showClear) has no accessible name, and
            ui/combobox.tsx does not export it, so it is rebuilt here with one. */}
        {!!value && !disabled && (
          <InputGroupAddon align="inline-end">
            <ComboboxPrimitive.Clear
              data-slot="combobox-clear"
              aria-label="Clear"
              render={<InputGroupButton variant="ghost" size="icon-xs" />}
            >
              <XIcon className="pointer-events-none" />
            </ComboboxPrimitive.Clear>
          </InputGroupAddon>
        )}
      </ComboboxInput>
      <ComboboxContent>
        <ComboboxEmpty>{emptyText}</ComboboxEmpty>
        <ComboboxList>
          {(item: string) => (
            <ComboboxItem key={item} value={item}>
              {item}
            </ComboboxItem>
          )}
        </ComboboxList>
      </ComboboxContent>
    </Combobox>
  );
}

export function ProgressBar({
  value,
  label,
  compact = false,
}: { value: number; label?: string; compact?: boolean }) {
  // Clamp both ends, and treat a missing or NaN progress as 0. `Math.min` alone
  // let a negative or undefined value through as `width: -5%` / `width: NaN%`.
  const pct = Number.isFinite(value) ? Math.max(0, Math.min(100, value)) : 0;
  const aria = {
    role: "progressbar" as const,
    "aria-valuenow": Math.round(pct),
    "aria-valuemin": 0,
    "aria-valuemax": 100,
    "aria-label": label,
  };

  // `compact` is the table-cell form: a short bar with the percentage beside it,
  // so a row reads at a glance without a full-width bar blowing out the column.
  if (compact) {
    return (
      <div className="flex items-center gap-2" title={label} {...aria}>
        <div className="h-1.5 w-16 overflow-hidden rounded-full bg-gray-200">
          <div
            className="h-full rounded-full bg-blue-600 transition-all duration-300"
            style={{ width: `${pct}%` }}
          />
        </div>
        <span className="text-xs text-gray-600">{Math.round(pct)}%</span>
      </div>
    );
  }
  return (
    <div className="space-y-1" {...aria}>
      {label && <p className="text-xs text-gray-500">{label}</p>}
      <Progress value={pct} className="h-2" />
    </div>
  );
}

export function Card({ className, ...props }: ComponentProps<"div">) {
  // The pages put content straight into Card (no CardContent), so keep the old
  // p-6 padding and block-like spacing. overflow-visible lets dropdowns inside a
  // card (Projects > Import) show; pages that want clipping pass overflow-hidden.
  return <ShadcnCard className={cn("gap-0 overflow-visible p-6", className)} {...props} />;
}

export function ErrorAlert({ className, ...props }: ComponentProps<typeof Alert>) {
  // Keeps the red box the pages had: red-50 fill, red-200 edge, red-700 text.
  return (
    <Alert
      variant="destructive"
      className={cn("border-red-200 bg-red-50 text-red-700", className)}
      {...props}
    />
  );
}

// Tables keep the spacing the pages had: px-4 py-3 cells that wrap, a gray-50
// header, and no row hover unless a page asks for one.
export { ShadcnTable as Table, TableBody };

export function TableHeader({ className, ...props }: ComponentProps<typeof ShadcnTableHeader>) {
  return <ShadcnTableHeader className={cn("bg-gray-50", className)} {...props} />;
}

export function TableRow({ className, ...props }: ComponentProps<typeof ShadcnTableRow>) {
  return <ShadcnTableRow className={cn("hover:bg-transparent", className)} {...props} />;
}

export function TableHead({ className, ...props }: ComponentProps<typeof ShadcnTableHead>) {
  return <ShadcnTableHead className={cn("h-auto px-4 py-3 whitespace-normal", className)} {...props} />;
}

export function TableCell({ className, ...props }: ComponentProps<typeof ShadcnTableCell>) {
  return <ShadcnTableCell className={cn("px-4 py-3 whitespace-normal", className)} {...props} />;
}

export function RefreshButton({ onClick, label = "Refresh" }: { onClick: () => void; label?: string }) {
  const [spinning, setSpinning] = useState(false);
  return (
    <ShadcnButton
      variant="ghost"
      size="icon"
      aria-label={label}
      title={label}
      onClick={() => { setSpinning(true); onClick(); setTimeout(() => setSpinning(false), 500); }}
    >
      <RefreshCw className={cn("size-4 transition-transform duration-500", spinning && "rotate-180")} />
    </ShadcnButton>
  );
}

export function CopyButton({ text, label = "Copy" }: { text: string; label?: string }) {
  const [copied, setCopied] = useState(false);
  return (
    <Button variant="ghost" onClick={() => { navigator.clipboard.writeText(text); setCopied(true); setTimeout(() => setCopied(false), 1500); }}>
      <Copy className="size-3" /> {copied ? "Copied!" : label}
    </Button>
  );
}
