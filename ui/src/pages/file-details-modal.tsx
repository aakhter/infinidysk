import i18n from "../i18n";
import { useState } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { api, body, type Schemas } from "../api/client";
import { Failure } from "../ui";
import { Dialog, DialogContent, DialogDescription, DialogHeader, DialogTitle } from "@/components/ui/dialog";
import { Details, RemoveDialog } from "./explorer";
import { Player } from "./player";

export default function FileDetailsModal({ id, onClose, onRestoreFocus }: { id: string; onClose: () => void; onRestoreFocus: () => void }) {
  const client = useQueryClient();
  const [removing, setRemoving] = useState<string>();
  const [playing, setPlaying] = useState<Schemas["FileEntry"]>();
  const check = useMutation({
    mutationFn: (id: string) => body(api.POST("/api/v1/files/{id}/check", { params: { path: { id } } })),
    onSuccess: () => client.invalidateQueries({ queryKey: ["file", id] }),
  });
  return (
    <>
      <Dialog open={!playing && !removing} onOpenChange={(open) => { if (!open && !playing && !removing) onClose(); }}>
        <DialogContent className="sm:max-w-4xl" onCloseAutoFocus={(event) => { event.preventDefault(); if (!playing && !removing) onRestoreFocus(); }}>
          <DialogHeader>
            <DialogTitle>{i18n.t("file_details_modal.file_details")}</DialogTitle>
            <DialogDescription>{i18n.t("file_details_modal.source_health_library_links_and_current_cache")}</DialogDescription>
          </DialogHeader>
          <Details id={id} embedded onClose={onClose} onRemove={setRemoving} actions={{
            play: setPlaying,
            check: (item) => check.mutate(item),
          }} />
          {check.error && <Failure error={check.error} />}
          {check.isSuccess && <p role="status">{i18n.t("file_details_modal.health_check_started")}</p>}
        </DialogContent>
      </Dialog>
      {removing && (
        <RemoveDialog id={removing} open onOpenChange={(open) => !open && setRemoving(undefined)} onRemoved={onClose} />
      )}
      {playing && <Player entry={playing} onClose={() => setPlaying(undefined)} />}
    </>
  );
}
