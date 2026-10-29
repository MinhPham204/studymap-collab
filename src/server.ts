import "dotenv/config";
import { Server } from "@hocuspocus/server";
import Redis from "ioredis";
import * as Y from "yjs";

type RoomEntry = { connection: any; name: string };
const rooms = new Map<string, Map<string, RoomEntry>>();

const REDIS_HOST = process.env.REDIS_HOST || "localhost";
const REDIS_PORT = parseInt(process.env.REDIS_PORT || "6382", 10);
const REDIS_STREAM_KEY =
  process.env.REDIS_STREAM_KEY || "roadmap-document-updates";
const ROADMAP_SERVICE_URL =
  process.env.ROADMAP_SERVICE_URL || "http://localhost:8083/road-map";
const HOCUSPOCUS_PORT = parseInt(process.env.HOCUSPOCUS_PORT || "1234", 10);
const HOCUSPOCUS_DEBOUNCE_MS = parseInt(process.env.HOCUSPOCUS_DEBOUNCE_MS || "2000", 10);
const HOCUSPOCUS_MAX_DEBOUNCE_MS = parseInt(process.env.HOCUSPOCUS_MAX_DEBOUNCE_MS || "10000", 10);

async function start() {
  // --- Redis connection ---
  const redis = new Redis({
    host: REDIS_HOST,
    port: REDIS_PORT,
    retryStrategy(times) {
      const delay = Math.min(times * 500, 5000);
      console.warn(
        `Redis reconnect attempt #${times}, retrying in ${delay}ms...`,
      );
      return delay;
    },
    maxRetriesPerRequest: 3,
  });

  redis.on("connect", () => {
    console.log(`Redis connected OK (${REDIS_HOST}:${REDIS_PORT})`);
  });

  redis.on("error", (err) => {
    console.error("Redis connection error:", err.message);
  });

  const acknowledgementSubscriber = redis.duplicate();
  const checkpointRequestSubscriber = redis.duplicate();

  const server = new Server({
    debounce: HOCUSPOCUS_DEBOUNCE_MS,
    maxDebounce: HOCUSPOCUS_MAX_DEBOUNCE_MS,
    async onAuthenticate({ documentName, token }) {
      if (!token) throw new Error("authentication-required");

      const response = await fetch(
        `${ROADMAP_SERVICE_URL}/api/roadmap/${encodeURIComponent(documentName)}/draft`,
        { headers: { Authorization: `Bearer ${token}` } },
      );
      if (!response.ok) {
        throw new Error(response.status === 403 ? "roadmap-edit-forbidden" : "draft-load-failed");
      }

      const envelope = await response.json() as { result?: any };
      const draft = envelope.result;
      if (!draft || draft.roadmapId !== documentName) {
        throw new Error("invalid-draft-response");
      }

      // Restore Redis sequence after a Redis restart without lowering an existing counter.
      await redis.set(
        `roadmap-draft-sequence:${documentName}`,
        String(draft.checkpointSequence ?? 0),
        "NX",
      );
      return { draft };
    },

    async onConnect({ documentName }) {
      if (!rooms.has(documentName)) {
        rooms.set(documentName, new Map());
      }
    },

    async onDisconnect({ documentName, socketId }) {
      const room = rooms.get(documentName);
      if (!room) return;
      const myId = socketId;
      if (!myId) return;
      room.delete(myId);
      if (room.size === 0) {
        rooms.delete(documentName);
        return;
      }
      const exitMsg = JSON.stringify({ type: "user_exit", id: myId });
      room.forEach(({ connection: c }) => c.sendStateless(exitMsg));
    },

    async onStateless({ payload, connection, documentName }) {
      let msg: any;
      try {
        msg = JSON.parse(payload);
      } catch (e) {
        console.error("[onStateless] Malformed payload, ignoring:", payload);
        return;
      }
      const room = rooms.get(documentName);
      if (!room) return;
      const myId = (connection as any).socketId as string;

      if (msg.type === "join") {
        room.set(myId, { connection, name: msg.name });
        connection.sendStateless(JSON.stringify({ type: "connected", id: myId }));
        const users = Array.from(room.entries()).map(([id, u]) => ({ id, name: u.name }));
        const usersMsg = JSON.stringify({ type: "room_users", users });
        room.forEach(({ connection: c }) => c.sendStateless(usersMsg));
      } else if (msg.type === "offer") {
        room.get(msg.to)?.connection.sendStateless(
          JSON.stringify({ type: "getOffer", from: myId, sdp: msg.sdp }),
        );
      } else if (msg.type === "answer") {
        room.get(msg.to)?.connection.sendStateless(
          JSON.stringify({ type: "getAnswer", from: myId, sdp: msg.sdp }),
        );
      } else if (msg.type === "candidate") {
        room.get(msg.to)?.connection.sendStateless(
          JSON.stringify({ type: "getCandidate", from: myId, candidate: msg.candidate }),
        );
      } else if (msg.type === "user_exit") {
        room.delete(myId);
        const exitMsg = JSON.stringify({ type: "user_exit", id: myId });
        room.forEach(({ connection: c }) => c.sendStateless(exitMsg));
      }
    },

    async onLoadDocument({ documentName, document, context }) {
      const roadmap = context?.draft;
      if (!roadmap || roadmap.roadmapId !== documentName) {
        throw new Error("draft-not-loaded");
      }

      const nodesMap = document.getMap("nodes");
      const edgesMap = document.getMap("edges");
      const metaMap = document.getMap("meta");
      const roadmapInfo = document.getMap("roadmapInfo");

      // tránh ghi đè khi đã có dữ liệu
      // if (nodesMap.size > 0) return;

      document.transact(() => {
        metaMap.set("name", roadmap.name);
        (roadmap.nodes ?? []).forEach((node: any) => {
          nodesMap.set(node.nodeId, node);
        });
        (roadmap.edges ?? []).forEach((edge: any) => {
          edgesMap.set(edge.edgeId, edge);
        });

        // category is optional (e.g. AI-generated roadmaps are uncategorized);
        // guard against null so hydration never aborts and leaves a blank editor.
        roadmapInfo.set("roadmapInfo", {
          name: roadmap.name,
          description: roadmap.description,
          category: roadmap.category
            ? {
                id: roadmap.category.id,
                name: roadmap.category.name,
                description: roadmap.category.description,
              }
            : null,
        });
      });
      console.log(`Loaded Draft ${roadmap.checkpointId ?? "initial"} for ${documentName}`);
    },

    async onStoreDocument({ documentName, document, context }) {
      const roadmapId = documentName;
      const publishRequestId = context?.publishRequestId as string | undefined;

      try {
        const nodesMap = document.getMap("nodes");
        const edgesMap = document.getMap("edges");
        const roadmapInfoMap = document.getMap("roadmapInfo");

        // Extract current state from Y.Maps
        const nodes: any[] = [];
        nodesMap.forEach((value, key) => {
          nodes.push(value);
        });

        const edges: any[] = [];
        edgesMap.forEach((value, key) => {
          edges.push(value);
        });

        const roadmapInfo = roadmapInfoMap.get("roadmapInfo") || {};

        const checkpointSequence = await redis.incr(
          `roadmap-draft-sequence:${roadmapId}`,
        );
        const checkpointId = `${roadmapId}:${checkpointSequence}`;
        const stateVector = Buffer.from(
          Y.encodeStateVector(document),
        ).toString("base64");

        // Publish a versioned full snapshot to the Draft stream.
        await redis.xadd(
          REDIS_STREAM_KEY,
          "*",
          "eventType",
          "DRAFT_CHECKPOINT",
          "roadmapId",
          roadmapId,
          "checkpointId",
          checkpointId,
          "checkpointSequence",
          checkpointSequence.toString(),
          "stateVector",
          stateVector,
          "publishRequestId",
          publishRequestId ?? "",
          "nodes",
          JSON.stringify(nodes),
          "edges",
          JSON.stringify(edges),
          "roadmapInfo",
          JSON.stringify(roadmapInfo),
          "timestamp",
          new Date().toISOString(),
        );

        console.log(
          `📤 Published DRAFT_CHECKPOINT ${checkpointId} for roadmap: ${roadmapId} (${nodes.length} nodes, ${edges.length} edges)`,
        );
        if (publishRequestId) {
          await redis.set(
            `roadmap:checkpoint-request-status:${roadmapId}:${publishRequestId}`,
            JSON.stringify({ status: "ENQUEUED", checkpointId, checkpointSequence }),
            "EX",
            60,
          );
        }
      } catch (err: any) {
        console.error(
          `❌ Failed to publish to Redis Stream for roadmap ${roadmapId}:`,
          err.message,
        );
        document.broadcastStateless(JSON.stringify({ type: "checkpoint_failed" }));
        if (publishRequestId) {
          await redis.set(
            `roadmap:checkpoint-request-status:${roadmapId}:${publishRequestId}`,
            JSON.stringify({ status: "FAILED" }),
            "EX",
            60,
          ).catch(() => undefined);
        }
        // Do not report persistence success. Hocuspocus will retry the latest state
        // on a subsequent document update or an explicit checkpoint request.
        throw err;
      }
    },
  });

  await acknowledgementSubscriber.subscribe("roadmap-draft-checkpoint-acks");
  acknowledgementSubscriber.on("message", (channel, payload) => {
    if (channel !== "roadmap-draft-checkpoint-acks") return;
    try {
      const acknowledgement = JSON.parse(payload);
      const document = server.hocuspocus.documents.get(acknowledgement.roadmapId);
      document?.broadcastStateless(JSON.stringify({
        type: "checkpoint_saved",
        checkpointId: acknowledgement.checkpointId,
        checkpointSequence: acknowledgement.checkpointSequence,
        stateVector: acknowledgement.stateVector,
      }));
    } catch (error) {
      console.error("Failed to broadcast Draft checkpoint acknowledgement:", error);
    }
  });

  await checkpointRequestSubscriber.subscribe("roadmap-draft-checkpoint-requests");
  checkpointRequestSubscriber.on("message", async (channel, payload) => {
    if (channel !== "roadmap-draft-checkpoint-requests") return;
    let request: { roadmapId?: string; publishRequestId?: string };
    try {
      request = JSON.parse(payload);
    } catch {
      console.error("Ignoring malformed checkpoint request");
      return;
    }
    const { roadmapId, publishRequestId } = request;
    if (!roadmapId || !publishRequestId) return;
    const document = server.hocuspocus.documents.get(roadmapId);
    // Pub/Sub reaches every Hocuspocus replica. A replica without this document
    // must stay silent; another replica may own it and will capture the checkpoint.
    if (!document) return;

    try {
      await server.hocuspocus.storeDocumentHooks(document, {
        instance: server.hocuspocus,
        clientsCount: document.getConnectionsCount(),
        context: { publishRequestId },
        document,
        documentName: roadmapId,
        requestHeaders: {},
        requestParameters: new URLSearchParams(),
        socketId: "publish-checkpoint",
      }, true);
    } catch (error) {
      console.error(`Could not capture checkpoint for ${roadmapId}:`, error);
      await redis.set(
        `roadmap:checkpoint-request-status:${roadmapId}:${publishRequestId}`,
        JSON.stringify({ status: "FAILED" }),
        "EX",
        60,
      );
    }
  });

  server.listen(HOCUSPOCUS_PORT);
  console.log(`Hocuspocus server is running on port ${HOCUSPOCUS_PORT}`);
}

start();
