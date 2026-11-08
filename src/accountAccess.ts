export type AccountRoomEntry = { connection: { close: (event: { code: number; reason: string }) => void; sendStateless: (payload: string) => void }; name: string; userId: string };
export type AccountRooms = Map<string, Map<string, AccountRoomEntry>>;

export function tokenSubject(token: string): string | undefined {
  try {
    const encodedPayload = token.split(".")[1];
    if (!encodedPayload) return undefined;
    const payload = JSON.parse(Buffer.from(encodedPayload, "base64url").toString("utf8"));
    return typeof payload.sub === "string" ? payload.sub : undefined;
  } catch {
    return undefined;
  }
}

export function closeDisabledUserConnections(rooms: AccountRooms, userId: string): number {
  let closed = 0;
  for (const [documentName, room] of rooms) {
    for (const [socketId, entry] of room) {
      if (entry.userId !== userId) continue;
      try {
        entry.connection.close({ code: 1008, reason: "account-disabled" });
      } catch {
        // Keep closing the user's remaining sockets even if one socket is already gone.
      }
      room.delete(socketId);
      closed += 1;
    }
    if (room.size === 0) rooms.delete(documentName);
  }
  return closed;
}

export function isAccountDisabled(userId: string | undefined, disabledUsers: Set<string>): boolean {
  return Boolean(userId && disabledUsers.has(userId));
}

export async function reconcileAccountAccess(
  rooms: AccountRooms,
  disabledUsers: Set<string>,
  isAccountActive: (userId: string) => Promise<boolean>,
): Promise<number> {
  const userIds = new Set(Array.from(rooms.values()).flatMap(room =>
    Array.from(room.values()).map(entry => entry.userId).filter(Boolean)));
  let closed = 0;
  await Promise.all(Array.from(userIds, async userId => {
    try {
      if (await isAccountActive(userId)) return;
    } catch {
      // Fail closed if the account service cannot verify a connected user.
    }
    disabledUsers.add(userId);
    closed += closeDisabledUserConnections(rooms, userId);
  }));
  return closed;
}
