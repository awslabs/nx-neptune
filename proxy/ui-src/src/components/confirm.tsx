import { createContext, useCallback, useContext, useRef, useState, type ReactNode } from "react";
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from "@/components/ui/alert-dialog";

// A styled replacement for window.confirm(). `await confirm({...})` resolves
// true when the user confirms and false when they cancel or dismiss.

export interface ConfirmOptions {
  title: string;
  description?: string;
  /** Text on the confirm button. Defaults to "Confirm". */
  confirmLabel?: string;
  /** Styles the confirm button as destructive. */
  destructive?: boolean;
}

type ConfirmFn = (options: ConfirmOptions) => Promise<boolean>;

const ConfirmContext = createContext<ConfirmFn | null>(null);

export function ConfirmProvider({ children }: { children: ReactNode }) {
  const [open, setOpen] = useState(false);
  // Kept after closing so the text does not blank out during the close animation.
  const [options, setOptions] = useState<ConfirmOptions | null>(null);
  const [resolver, setResolver] = useState<((ok: boolean) => void) | null>(null);
  // The element that had focus when the prompt opened. The dialog is opened from
  // state, not a Radix trigger, so Radix has nothing to give focus back to.
  const returnFocus = useRef<HTMLElement | null>(null);

  const confirm = useCallback<ConfirmFn>((opts) => {
    return new Promise<boolean>((resolve) => {
      returnFocus.current = document.activeElement instanceof HTMLElement ? document.activeElement : null;
      setOptions(opts);
      setResolver(() => resolve);
      setOpen(true);
    });
  }, []);

  function settle(ok: boolean) {
    resolver?.(ok);
    setResolver(null);
    setOpen(false);
  }

  return (
    <ConfirmContext.Provider value={confirm}>
      {children}
      <AlertDialog open={open} onOpenChange={(next) => { if (!next) settle(false); }}>
        <AlertDialogContent
          onCloseAutoFocus={(e) => {
            // Give focus back to the button that asked, as window.confirm() did.
            // If it is gone (its row was deleted), leave focus where Radix puts it.
            const el = returnFocus.current;
            returnFocus.current = null;
            if (el?.isConnected) {
              e.preventDefault();
              el.focus();
            }
          }}
        >
          <AlertDialogHeader>
            <AlertDialogTitle>{options?.title}</AlertDialogTitle>
            {options?.description && <AlertDialogDescription>{options.description}</AlertDialogDescription>}
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>Cancel</AlertDialogCancel>
            <AlertDialogAction
              variant={options?.destructive ? "destructive" : "default"}
              onClick={() => settle(true)}
            >
              {options?.confirmLabel ?? "Confirm"}
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    </ConfirmContext.Provider>
  );
}

// Outside a ConfirmProvider (a page rendered on its own in a test) this falls
// back to the browser's confirm(), so such a page still asks.
export function useConfirm(): ConfirmFn {
  const ctx = useContext(ConfirmContext);
  return ctx ?? (async ({ title, description }) => window.confirm(description ? `${title} ${description}` : title));
}
