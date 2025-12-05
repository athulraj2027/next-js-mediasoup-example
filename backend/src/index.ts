import express from "express";
import cors from "cors";
import http from "http";
import { Server } from "socket.io";
import {
  closeProducer,
  connectWebRtcTransport,
  consume,
  createProducer,
  createTransport,
  getAllProducers,
  getRtpCapabilities,
  joinRoom,
  resumeConsumer,
  startMediaSoupServer,
  userDisconnected,
} from "./mediasoup/mediasoup";

const app = express();

const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: "http://localhost:3000", methods: ["GET", "POST"] },
});

io.use((socket, next) => {
  const token = socket.handshake.auth.token;
  if (token === "your-secret-dev-token-123") {
    // change this
    return next();
  }
  return next(new Error("unauthorized"));
});

app.use(cors());

await startMediaSoupServer();
io.on("connection", async (socket) => {
  console.log("new user connected as : ", socket.id);

  socket.on("join-room", async () => {
    await joinRoom(socket);
  });

  socket.on("routerRtpCapabilities", async (cb) => {
    try {
      const rtp = await getRtpCapabilities();
      cb(rtp);
    } catch (error) {
      console.log("Failed to get router capabilities :", error);
    }
  });

  socket.on("get-allProducers", async (cb) => {
    getAllProducers(socket, cb);
  });

  socket.on("create-transport", async ({ recv }, cb) => {
    try {
      const transportParams = await createTransport(recv, socket);
      cb(transportParams);
    } catch (error) {
      console.log("Error in creating transport :", error);
      cb(error);
    }
  });

  socket.on(
    "connect-transport",
    async ({ transportId, dtlsParameters }, cb) => {
      console.log("connecting transport : ", transportId);
      await connectWebRtcTransport(transportId, dtlsParameters, socket);
      cb();
    }
  );

  socket.on("produce", async ({ transportId, kind, rtpParameters }, cb) => {
    const producerId = await createProducer(
      socket,
      transportId,
      kind,
      rtpParameters
    );

    cb(producerId);
  });

  socket.on(
    "consume",
    async ({ producerId, rtpCapabilities, transportId, socketId }, cb) => {
      await consume(
        producerId,
        rtpCapabilities,
        transportId,
        socketId,
        socket,
        cb
      );
    }
  );

  socket.on("resume-consumer", async ({ consumerId }, ack) => {
    console.log("Resuming consumer:", consumerId);
    await resumeConsumer(consumerId, socket);
  });

  socket.on("close-producer", async ({ producerId }) => {
    await closeProducer(producerId, socket);
  });

  socket.on("disconnect", async (reason) => {
    console.log(`User disconnected: ${socket.id} | ${reason}`);
    await userDisconnected(socket);
  });
});

server.listen(3001, () => {
  console.log(`Server is listening on port 3001`);
});
