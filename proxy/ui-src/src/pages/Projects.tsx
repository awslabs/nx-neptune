import { useState, useRef } from "react";
import { useNavigate } from "react-router";
import { projectApi } from "../api";
import { Card, Button, TextInput } from "../components/ui";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";

export function Projects() {
  const [name, setName] = useState("");
  const [importStatus, setImportStatus] = useState<string | null>(null);
  const fileInputRef = useRef<HTMLInputElement>(null);
  const navigate = useNavigate();

  async function handleCreate() {
    if (!name.trim()) return;
    const project = await projectApi.create(name.trim());
    setName("");
    window.dispatchEvent(new Event("projects-changed"));
    navigate(`/projections?project=${project.id}`);
  }

  async function handleFileSelected(e: React.ChangeEvent<HTMLInputElement>) {
    const file = e.target.files?.[0];
    if (!file) return;

    try {
      const text = await file.text();
      const data = JSON.parse(text);
      const result = await projectApi.importProject(data);
      setImportStatus(`Imported project "${result.imported.name}" successfully.`);
      window.dispatchEvent(new Event("projects-changed"));
    } catch (err) {
      setImportStatus(`Import failed: ${err instanceof Error ? err.message : "Invalid file"}`);
    }

    // Reset input so the same file can be re-selected
    e.target.value = "";
  }

  return (
    <div className="mx-auto max-w-2xl space-y-6">
      <h1 className="text-lg font-semibold">Projects</h1>
      <p className="text-sm text-muted-foreground">
        A project is a logical group for your projections. Create a project here, then select it on the Import page to associate projections with it.
      </p>

      <Card>
        <h2 className="mb-3 text-sm font-medium">Create Project</h2>
        <div className="flex gap-2">
          <TextInput
            className="flex-1"
            placeholder="Project name"
            value={name}
            onChange={(e) => setName(e.target.value)}
            onKeyDown={(e) => e.key === "Enter" && handleCreate()}
          />
          <Button onClick={handleCreate} disabled={!name.trim()}>Create</Button>
          <DropdownMenu>
            <DropdownMenuTrigger asChild>
              <Button>Import</Button>
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end">
              <DropdownMenuItem onSelect={() => fileInputRef.current?.click()}>Upload file</DropdownMenuItem>
            </DropdownMenuContent>
          </DropdownMenu>
          <input
            ref={fileInputRef}
            type="file"
            accept=".json,application/json"
            className="hidden"
            onChange={handleFileSelected}
            aria-label="Import project file"
          />
        </div>
        {importStatus && (
          <p className="mt-2 text-sm text-muted-foreground">{importStatus}</p>
        )}
      </Card>
    </div>
  );
}
