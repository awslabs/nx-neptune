import { describe, it, expect } from "vitest";
import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { ConfirmProvider, useConfirm } from "./confirm";

function Harness({ onResult }: { onResult: (ok: boolean) => void }) {
  const confirm = useConfirm();
  return (
    <button
      onClick={async () =>
        onResult(await confirm({ title: "Delete graph g?", description: "This cannot be undone.", confirmLabel: "Delete", destructive: true }))
      }
    >
      Go
    </button>
  );
}

function setup() {
  const results: boolean[] = [];
  render(
    <ConfirmProvider>
      <Harness onResult={(ok) => results.push(ok)} />
    </ConfirmProvider>,
  );
  return results;
}

describe("useConfirm", () => {
  it("shows the title, the description and the confirm label", async () => {
    setup();
    await userEvent.click(screen.getByText("Go"));

    const dialog = await screen.findByRole("alertdialog");
    expect(dialog).toHaveTextContent("Delete graph g?");
    expect(dialog).toHaveTextContent("This cannot be undone.");
    expect(screen.getByRole("button", { name: "Delete" })).toBeInTheDocument();
  });

  it("resolves true when confirmed", async () => {
    const results = setup();
    await userEvent.click(screen.getByText("Go"));
    await userEvent.click(await screen.findByRole("button", { name: "Delete" }));

    expect(results).toEqual([true]);
  });

  it("resolves false on Cancel", async () => {
    const results = setup();
    await userEvent.click(screen.getByText("Go"));
    await userEvent.click(await screen.findByRole("button", { name: "Cancel" }));

    expect(results).toEqual([false]);
  });

  it("resolves false on Escape", async () => {
    const results = setup();
    await userEvent.click(screen.getByText("Go"));
    await screen.findByRole("alertdialog");
    await userEvent.keyboard("{Escape}");

    expect(results).toEqual([false]);
  });

  it("gives focus back to the button that opened it", async () => {
    setup();
    const go = screen.getByText("Go");
    await userEvent.click(go);
    await userEvent.click(await screen.findByRole("button", { name: "Cancel" }));

    await waitFor(() => expect(go).toHaveFocus());
  });
});
