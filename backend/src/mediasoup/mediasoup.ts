import * as mediasoup from "mediasoup";
import {
  Consumer,
  DtlsParameters,
  MediaKind,
  Producer,
  Router,
  Transport,
  WebRtcTransport,
  Worker,
} from "mediasoup/types";
import { Socket } from "socket.io";

interface Peer {
  socketId: string;
  transports: {
    send?: Transport | null;
    recv?: Transport | null;
  };
  producers: {
    video?: Producer | null;
    audio?: Producer | null;
    // can addd screen later
  };

  consumers: Map<
    string,
    {
      consumer: Consumer;
      producerSocketId: string; // Who it's consuming from
      producerId: string;
      kind: "audio" | "video" | "screen";
    }
  >;
}

const peers: Map<string, Peer> = new Map();
const consumers: Map<string, Consumer> = new Map();

let worker: Worker;
let router: Router;

export async function startMediaSoupServer() {
  try {
    worker = await mediasoup.createWorker({
      rtcMinPort: 20000,
      rtcMaxPort: 20100,
      logLevel: "warn",
      logTags: [],
    });

    console.log("new worker created ..");
    worker.on("died", (error) => {
      console.error("mediasoup worker has died", error);
      process.exit(1);
    });
    router = await worker.createRouter({
      mediaCodecs: [
        {
          kind: "audio",
          mimeType: "audio/opus",
          clockRate: 48000,
          channels: 2,
        },
        {
          kind: "video",
          mimeType: "video/VP8",
          clockRate: 90000,
        },
      ],
    });
  } catch (error) {
    console.log("starting mediasoup failed : ", error);
  }
}

// At the top of your file - GLOBAL state

export async function joinRoom(socket: Socket) {
  const newPeer = {
    socketId: socket.id,
    transports: { recv: null, send: null },
    producers: { video: null, audio: null },
    consumers: new Map(),
  };

  peers.set(socket.id, newPeer);

  socket.join("room");
  socket.to("room").emit("new-user-joined", {
    message: `${socket.id} joined the room`,
    socketId: socket.id,
  });

  console.log(` Total peers: ${peers.size}`);
}

export async function getRtpCapabilities() {
  return router.rtpCapabilities;
}
export function getAllProducers(socket: Socket, cb: any) {
  const result: any[] = [];

  for (const peer of peers.values()) {
    if (peer.socketId === socket.id) continue;
    if (peer.producers.video) {
      result.push({
        id: peer.producers.video.id,
        kind: "video",
        socketId: peer.socketId,
      });
    }

    if (peer.producers.audio) {
      result.push({
        id: peer.producers.audio.id,
        kind: "audio",
        socketId: peer.socketId,
      });
    }
  }
  console.log("Existing producers : ", result);
  cb(result);
}

export async function createTransport(recv: boolean, socket: Socket) {
  try {
    const transport = await router.createWebRtcTransport({
      listenIps: ["127.0.0.1"], // or ["0.0.0.0"] — NO announcedIp!
      enableUdp: true,
      enableTcp: true,
      preferUdp: true,
      appData: { socketId: socket.id },
    });

    console.log("New transport created ... : ", transport.id);
    const peer = peers.get(socket.id);
    if (!peer) throw new Error("no peer found");
    if (recv) peer.transports.recv = transport;
    else peer.transports.send = transport;

    return {
      id: transport.id,
      iceParameters: transport.iceParameters,
      iceCandidates: transport.iceCandidates,
      dtlsParameters: transport.dtlsParameters,
    };
  } catch (error) {
    console.log("Failed to create transport...");
  }
}

export async function connectWebRtcTransport(
  transportId: string,
  dtlsParameters: DtlsParameters,
  socket: Socket
) {
  try {
    const peer = peers.get(socket.id);
    let transport: Transport;
    if (peer?.transports.recv?.id === transportId)
      transport = peer.transports.recv;
    else if (peer?.transports.send?.id === transportId)
      transport = peer.transports.send;
    else throw new Error(`Transport with id ${transportId} not found`);
    console.log("transport received : ", transport.id);
    await transport.connect({ dtlsParameters });
  } catch (error) {
    console.log("Failed ot connect transport : ", transportId);
  }
}

export async function createProducer(
  socket: Socket,
  transportId: string,
  kind: MediaKind,
  rtpParameters: any
) {
  try {
    const peer = peers.get(socket.id);
    const transport = peer?.transports.send;
    if (!transport) {
      throw new Error(`Transport with id ${transportId} not found`);
    }
    const producer = await transport.produce({
      kind,
      rtpParameters,
      appData: {},
    });

    if (kind === "video") peer.producers.video = producer;
    else if (kind === "audio") peer.producers.audio = producer;
    console.log("New producer created : ", producer.id);
    return producer.id;
  } catch (error) {
    console.log("Failed to produce...");
  }
}

export async function consume(
  producerId: string,
  rtpCapabilities: any,
  transportId: string,
  socketId: string,
  socket: Socket,
  cb: any
) {
  try {
    const peer = peers.get(socket.id);
    if (!peer) throw new Error("No peer found");
    // check whether already consuming
    const transport = peer?.transports.recv;
    console.log("TransportId : ", transportId);
    console.log("tranpsort.id : ", transport?.id);
    if (transport?.id !== transportId)
      return cb({ error: "transport not found" });

    if (!router.canConsume({ producerId, rtpCapabilities })) {
      return cb({ error: "cannot consume" });
    }
    for (const [, c] of peer.consumers.entries()) {
      if (c.producerId === producerId) {
        return cb({
          alreadyConsuming: true,
          id: c.consumer.id,
          kind: c.consumer.kind,
          rtpParameters: c.consumer.rtpParameters,
        });
      }
    }

    await transport
      .consume({ producerId, rtpCapabilities, paused: true })
      .then((consumer) => {
        console.log("Consumer created ...", consumer.id);
        peer?.consumers.set(consumer.id, {
          consumer,
          producerId,
          producerSocketId: socketId,
          kind: consumer.kind,
        });
        consumer.on("producerclose", () => {
          console.log("Producer closed → closing consumer", consumer.id);
          consumer.close();
          consumers.delete(consumer.id);
        });
        cb({
          producerId,
          id: consumer.id,
          kind: consumer.kind,
          rtpParameters: consumer.rtpParameters,
        });
      });
  } catch (error) {
    console.log("Consuming error...");
  }
}

export async function resumeConsumer(consumerId: string, socket: Socket) {
  const peer = peers.get(socket.id);
  if (!peer) throw new Error("No peer found");
  const consumerObj = peer.consumers.get(consumerId);
  if (!consumerObj) {
    console.warn("Consumer not found:", consumerId);
    return;
  }
  try {
    await consumerObj.consumer.resume();
    console.log("Consumer resumed:", consumerId);
  } catch (error) {
    console.log("Resuming failed ");
  }
}

export async function closeProducer(producerId: string, socket: Socket) {
  const peer = peers.get(socket.id);
  if (!peer) throw new Error("No peer found");
  const audioProducer = peer.producers.audio;
  const videoProducer = peer.producers.video;
  if (!audioProducer || !videoProducer) throw new Error("No producers found");
  await audioProducer.close();
  await videoProducer.close();
}

export async function userDisconnected(socket: Socket) {
  const peer = peers.get(socket.id);
  if (!peer) return;
  peer.transports.recv?.close();
  peer.transports.send?.close();
  peers.delete(socket.id);
  console.log("Peers ; ", peers);
  socket.to("room").emit("user-left", { socketId: socket.id });
}
