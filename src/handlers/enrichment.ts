import { SessionManager } from "../zalo/sessionManager.js";
import { ChatwootClient } from "../chatwoot/client.js";
import { ChatwootAppClient } from "../chatwoot/appClient.js";
import { EventLog, NOOP_LOG } from "../logging/eventLog.js";
import { ContactInfo } from "../zalo-oa/sharedInfo.js";
import { applyContactInfo } from "./contactInfoSink.js";

export interface ContactProfile { displayName: string; avatar?: string; sharedInfo?: ContactInfo; }

/** Resolve a contact's profile for OA accounts (which have no zca session). */
export type OaProfileResolver = (accountId: number, userId: string) => Promise<ContactProfile | null>;

/**
 * Download a Zalo avatar and re-host it as a Chatwoot contact avatar via the
 * Application API. Zalo's CDN returns content-type "image/jpg" which Chatwoot's
 * SafeFetch rejects when given as avatar_url, so we fetch the bytes ourselves,
 * normalise the content-type, and upload the binary directly. Best-effort.
 */
async function rehostAvatar(
  chatwoot: ChatwootClient,
  appClient: ChatwootAppClient,
  identifier: string,
  sourceId: string,
  avatarUrl: string | undefined,
  log: EventLog,
): Promise<void> {
  if (!avatarUrl || !appClient.enabled) return;
  try {
    const resp = await fetch(avatarUrl);
    if (!resp.ok) return;
    let ct = (resp.headers.get("content-type") || "image/jpeg").split(";")[0].trim().toLowerCase();
    if (ct === "image/jpg") ct = "image/jpeg";
    if (!ct.startsWith("image/")) return;
    const buf = Buffer.from(await resp.arrayBuffer());
    if (buf.length === 0 || buf.length > 5_000_000) return;
    const contactId = await chatwoot.getContactAccountId(identifier, sourceId);
    if (contactId == null) return;
    const ext = ct.includes("png") ? "png" : ct.includes("webp") ? "webp" : ct.includes("gif") ? "gif" : "jpg";
    await appClient.updateContactAvatar(contactId, buf, ct, `avatar.${ext}`);
    log.info({ event: "contact_avatar_rehosted", sourceId }, "avatar rehosted");
  } catch {
    // best-effort; avatar stays blank
  }
}

export function makeEnricher(
  sessions: SessionManager,
  chatwoot: ChatwootClient,
  appClient: ChatwootAppClient,
  oaProfile?: OaProfileResolver,
  log: EventLog = NOOP_LOG,
) {
  return async function enrich(
    accountId: number,
    sourceId: string,
    identifier: string,
    senderUid: string,
  ): Promise<void> {
    try {
      const profile = await sessions.getUserInfo(accountId, senderUid);
      await chatwoot.updateContact(identifier, sourceId, { name: profile.displayName, phoneNumber: profile.phone || undefined });
      await rehostAvatar(chatwoot, appClient, identifier, sourceId, profile.avatar, log);
      log.info({ event: "contact_enriched", accountId, sourceId, source: "zca" }, "contact enriched");
      return;
    } catch {
      // No zca session (e.g. an OA account) or the zalo lookup failed — fall back to the OA API.
    }
    if (!oaProfile) return;
    try {
      const p = await oaProfile(accountId, senderUid);
      if (p?.displayName) {
        await chatwoot.updateContact(identifier, sourceId, { name: p.displayName });
        await rehostAvatar(chatwoot, appClient, identifier, sourceId, p.avatar, log);
        log.info({ event: "contact_enriched", accountId, sourceId, source: "oa" }, "contact enriched");
        if (p.sharedInfo) await applyContactInfo(chatwoot, identifier, sourceId, p.sharedInfo, log);
      }
    } catch {
      // best-effort; leave the temporary name in place
    }
  };
}
