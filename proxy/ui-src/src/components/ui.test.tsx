import { describe, expect, it, vi } from "vitest";
import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";

import { useState } from "react";

import { ErrorAlert, ProgressBar, RefreshButton, SearchSelect } from "./ui";

describe("RefreshButton", () => {
  it("has an accessible name", () => {
    // It is icon-only, so without this a screen reader announces "button".
    render(<RefreshButton onClick={() => {}} />);

    expect(screen.getByRole("button", { name: "Refresh" })).toBeInTheDocument();
  });

  it("takes a caller-supplied label", () => {
    render(<RefreshButton onClick={() => {}} label="Refresh graphs" />);

    expect(
      screen.getByRole("button", { name: "Refresh graphs" }),
    ).toBeInTheDocument();
  });

  it("still invokes its handler", async () => {
    const onClick = vi.fn();
    render(<RefreshButton onClick={onClick} />);

    await userEvent.click(screen.getByRole("button", { name: "Refresh" }));

    expect(onClick).toHaveBeenCalledOnce();
  });
});

describe("ProgressBar", () => {
  it("shows the label and no percentage text in its default form", () => {
    render(<ProgressBar value={42} label="Running Athena query" />);

    expect(screen.getByText("Running Athena query")).toBeInTheDocument();
    expect(screen.queryByText("42%")).not.toBeInTheDocument();
  });

  it("shows the percentage in its compact form", () => {
    // The table-cell form the Projections page uses: a short bar plus the
    // number, where a full-width bar would blow out the column.
    render(<ProgressBar value={42} label="Importing" compact />);

    expect(screen.getByText("42%")).toBeInTheDocument();
  });

  it("is announced as a progress bar in both forms", () => {
    // Neither form carried a role, so the only thing a screen reader could
    // reach was the hover `title`.
    for (const compact of [false, true]) {
      const { unmount } = render(
        <ProgressBar value={42} label="Importing" compact={compact} />,
      );
      const bar = screen.getByRole("progressbar", { name: "Importing" });
      expect(bar).toHaveAttribute("aria-valuenow", "42");
      expect(bar).toHaveAttribute("aria-valuemin", "0");
      expect(bar).toHaveAttribute("aria-valuemax", "100");
      unmount();
    }
  });

  it("clamps a value outside 0-100 instead of rendering a negative width", () => {
    // `Math.min(100, value)` capped only the top, so a negative progress gave
    // `width: -20%` and an undefined one gave `width: NaN%`.
    render(<ProgressBar value={-20} label="Importing" compact />);
    expect(screen.getByText("0%")).toBeInTheDocument();
    expect(screen.getByRole("progressbar")).toHaveAttribute("aria-valuenow", "0");
  });

  it("treats a non-finite value as zero", () => {
    render(<ProgressBar value={NaN} label="Importing" compact />);
    expect(screen.getByText("0%")).toBeInTheDocument();
  });

  it("caps a value above 100", () => {
    render(<ProgressBar value={140} label="Importing" compact />);
    expect(screen.getByText("100%")).toBeInTheDocument();
  });

  it("rounds the percentage rather than printing a float", () => {
    render(<ProgressBar value={42.6} compact />);

    expect(screen.getByText("43%")).toBeInTheDocument();
  });

  it("keeps the label reachable as a title in compact form", () => {
    // The compact form has no room for the step label as text, so it must not
    // be dropped entirely — that was the regression in the Projections table.
    const { container } = render(
      <ProgressBar value={10} label="Creating graph" compact />,
    );

    expect(container.querySelector('[title="Creating graph"]')).not.toBeNull();
  });

  it("caps the fill at 100% when handed more", () => {
    const { container } = render(<ProgressBar value={150} />);

    // shadcn's Progress fills by sliding the indicator: full is translateX(0%).
    const fill = container.querySelector<HTMLElement>('[data-slot="progress-indicator"]');
    expect(fill?.style.transform).toBe("translateX(0%)");
  });
});

describe("ErrorAlert", () => {
  it("is announced as an alert with its text", () => {
    // Screen readers read a role="alert" box as soon as it appears.
    render(<ErrorAlert>boom</ErrorAlert>);

    expect(screen.getByRole("alert")).toHaveTextContent("boom");
  });

  it("passes props through, such as the test id Import relies on", () => {
    render(<ErrorAlert data-testid="import-error">boom</ErrorAlert>);

    expect(screen.getByTestId("import-error")).toHaveAttribute("role", "alert");
  });
});

describe("SearchSelect", () => {
  // A controlled host, like the Import page: the value is the page's state.
  function Host({ items, initial = "", emptyText }: { items: string[]; initial?: string; emptyText?: string }) {
    const [value, setValue] = useState(initial);
    return (
      <>
        <label htmlFor="pick">Database</label>
        <SearchSelect id="pick" value={value} onValueChange={setValue} items={items} emptyText={emptyText} />
      </>
    );
  }

  it("is named by its visible label", () => {
    render(<Host items={["a"]} />);

    expect(screen.getByRole("combobox", { name: "Database" })).toBeInTheDocument();
  });

  it("filters on a partial name, ignoring case", async () => {
    render(<Host items={["Finance", "sales", "finance_archive"]} />);
    await userEvent.type(screen.getByRole("combobox", { name: "Database" }), "FIN");

    const names = (await screen.findAllByRole("option")).map((o) => o.textContent);
    expect(names).toEqual(["Finance", "finance_archive"]);
  });

  it("empties the field when cleared", async () => {
    render(<Host items={["sales"]} initial="sales" />);
    const input = screen.getByRole("combobox", { name: "Database" });
    expect(input).toHaveValue("sales");

    await userEvent.click(screen.getByRole("button", { name: /clear/i }));

    expect(input).toHaveValue("");
  });

  it("shows the given empty text when there is nothing to pick", async () => {
    render(<Host items={[]} emptyText="No buckets found" />);
    await userEvent.click(screen.getByRole("combobox", { name: "Database" }));

    expect(await screen.findByText("No buckets found")).toBeInTheDocument();
  });

  it("draws at most 100 options at once", async () => {
    const many = Array.from({ length: 150 }, (_, i) => `bucket-${i}`);
    render(<Host items={many} />);
    await userEvent.click(screen.getByRole("combobox", { name: "Database" }));

    expect(await screen.findAllByRole("option")).toHaveLength(100);
  });
});
