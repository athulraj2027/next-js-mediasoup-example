"use client";

import { socket } from "@/lib/socket";
import { useCallback, useEffect, useRef, useState } from "react";
import * as mediasoupClient from "mediasoup-client";
import { Producer, RtpCapabilities, Transport } from "mediasoup-client/types";

export default function Home() {
  const [isConnected, setIsConnected] = useState(false);
  const [transport, setTransport] = useState("N/A");
  const initialized = useRef(false);
  const sendTransportRef = useRef<Transport | null>(null);
  const recvTransportRef = useRef<Transport | null>(null);
  const deviceRef = useRef<mediasoupClient.Device | null>(null);
  const localVideoRef = useRef<HTMLVideoElement>(null);
  const [isProducing, setIsProducing] = useState(false);
  const [peers, setPeers] = useState<string[]>([]);
  const videoProducerRef = useRef<Producer | null>(null);
  const audioProducerRef = useRef<Producer | null>(null);

  const [localStream, setLocalStream] = useState<MediaStream | null>(null);
  const [remoteStreams, setRemoteStreams] = useState<Map<string, MediaStream>>(
    new Map()
  );

  useEffect(() => {
    if (localVideoRef.current && localStream) {
      localVideoRef.current.srcObject = localStream;
    }
  }, [localStream]);

  const produce = async () => {
    console.log("Starting producing media ...");
    try {
      const transport = sendTransportRef.current;
      if (!transport) {
        console.log("No transport found");
        return;
      }
      const stream = await navigator.mediaDevices.getUserMedia({
        video: true,
        audio: true,
      });

      setLocalStream(stream);

      const videoTrack = stream.getVideoTracks()[0];
      const audioTrack = stream.getAudioTracks()[0];
      console.log("video track : ", videoTrack);
      console.log("audio track : ", audioTrack);
      if (videoTrack) {
        const videoProducer = await transport.produce({
          track: videoTrack,
          appData: { mediaType: "video" },
        });
        console.log("✅ Successfully producing video!", videoProducer.id);
        videoProducerRef.current = videoProducer;
      }
      if (audioTrack) {
        const audioProducer = await transport.produce({
          track: audioTrack,
          appData: { mediaType: "audio" },
        });
        console.log("✅ Successfully producing audio!", audioProducer.id);
        audioProducerRef.current = audioProducer;
      }
      setIsProducing(true);
    } catch (error) {
      console.error("error in producing : ", error);
    }
  };

  const consume = async () => {
    if (!deviceRef.current || !recvTransportRef.current) {
      console.error("Device or recvTransport not ready");
      return;
    }
    socket.emit("get-allProducers", (producers: []) => {
      console.log("Got existing producers : ", producers);
      producers.forEach(
        (producer: { id: string; kind: string; socketId: string }) => {
          console.log("id ; ", producer.id);
          const { rtpCapabilities } = deviceRef.current;
          socket.emit(
            "consume",
            {
              producerId: producer.id,
              rtpCapabilities,
              transportId: recvTransportRef.current?.id,
              socketId: producer.socketId,
            },
            async (response: any) => {
              if (response.error) {
                console.error("Consume failed:", response.error);
                return;
              }
              const { alreadyConsuming, producerId, id, kind, rtpParameters } =
                response;
              if (alreadyConsuming) {
                console.log("The stream already being consumed");
                return;
              }

              const consumer = await recvTransportRef.current?.consume({
                id,
                producerId,
                kind,
                rtpParameters,
              });

              socket.emit("resume-consumer", { consumerId: id });
              const stream = new MediaStream();
              stream.addTrack(consumer!.track);

              setRemoteStreams((prev) => {
                const updated = new Map(prev);
                let peerStream = updated.get(producer.socketId);
                if (!peerStream) {
                  peerStream = new MediaStream();
                  updated.set(producer.socketId, peerStream);
                }
                peerStream?.addTrack(consumer!.track);
                return updated;
              });

              console.log("Consuming track:", consumer!.track);
            }
          );
        }
      );
    });
  };

  const stopProducing = async () => {
    console.log("Stopping production...");

    try {
      // 1. Close video producer
      if (videoProducerRef.current) {
        socket.emit("close-producer", {
          producerId: videoProducerRef.current.id,
        });

        videoProducerRef.current.close();
        videoProducerRef.current = null;
      }

      // 2. Close audio producer
      if (audioProducerRef.current) {
        socket.emit("close-producer", {
          producerId: audioProducerRef.current.id,
        });

        audioProducerRef.current.close();
        audioProducerRef.current = null;
      }

      // 3. Stop media tracks
      if (localStream) {
        localStream.getTracks().forEach((t) => t.stop());
        setLocalStream(null);
      }

      // 4. Clear local video element
      if (localVideoRef.current) {
        localVideoRef.current.srcObject = null;
      }

      setIsProducing(false);
      console.log("Stopped producing media.");
    } catch (error) {
      console.error("Error while stopping producing:", error);
    }
  };

  const getRtpCapabilities = useCallback(async (rtp: any) => {
    try {
      socket.emit("join-room");
      console.log("rtp :", rtp);
      const device = await createDevice(rtp);
      console.log("Device created and loaded :", device);
      deviceRef.current = device;

      // create send transport
      socket.emit("create-transport", { recv: false }, async (params: any) => {
        try {
          console.log("params for send transport : ", params);
          const transport = device.createSendTransport(params);
          console.log("transport created : ");
          transport.on("connect", async ({ dtlsParameters }, cb, erback) => {
            console.log(
              "Connect event fired. Sending DTLS parameters to server..."
            );

            socket.emit(
              "connect-transport",
              {
                transportId: transport.id,
                dtlsParameters,
              },
              () => {
                console.log("Server confirmed the connection.");
                cb();
              }
            );
          });

          transport.on("produce", ({ kind, rtpParameters }, cb, errback) => {
            socket.emit(
              "produce",
              {
                transportId: transport.id,
                kind,
                rtpParameters,
              },
              (producerId: string) => {
                cb({ id: producerId });
              }
            );
          });

          sendTransportRef.current = transport;
        } catch (error) {
          console.log("Error in creating transport : ", error);
        }
      });

      // create recv transport
      socket.emit("create-transport", { recv: true }, async (params: any) => {
        try {
          console.log("params for recv transport : ", params);
          const transport = device.createRecvTransport(params);
          transport.on("connect", async ({ dtlsParameters }, cb, erback) => {
            console.log(
              "Connect event fired. Sending DTLS parameters to server..."
            );

            socket.emit(
              "connect-transport",
              {
                transportId: transport.id,
                dtlsParameters,
              },
              () => {
                console.log("Server confirmed the connection.");
                cb();
              }
            );
          });

          recvTransportRef.current = transport;
        } catch (error) {
          console.log("Errror in creating recv transport : ", error);
        }
      });
    } catch (error) {
      console.log("Device creation or transport creation failed : ", error);
      return;
    }
  }, []);

  useEffect(() => {
    if (initialized.current) {
      console.log("Mediasoup already initialized, skipping...");
      return;
    }
    if (socket.connected) {
      initialized.current = true;
      socket.emit("routerRtpCapabilities", getRtpCapabilities);
      onConnect();
    } else {
      // If socket connects later
      const handleConnect = () => {
        if (!initialized.current) {
          initialized.current = true;
          socket.emit("routerRtpCapabilities", getRtpCapabilities);
        }
      };
      socket.on("connect", handleConnect);

      return () => socket.off("connect", handleConnect);
    }

    function onConnect() {
      setIsConnected(true);
      setTransport(socket.io.engine.transport.name);

      socket.io.engine.on("upgrade", (transport) => {
        setTransport(transport.name);
      });
    }

    function onDisconnect() {
      setIsConnected(false);
      setTransport("N/A");
    }

    socket.on("connect", onConnect);
    socket.on("disconnect", onDisconnect);
    socket.on("new-user-joined", ({ message, socketId }) => {
      alert(message);
      setPeers((prev) => [...prev, socketId]);
    });
    return () => {
      socket.off("connect", onConnect);
      socket.off("disconnect", onDisconnect);
      socket.off("new-user-joined");
    };
  }, [getRtpCapabilities]);

  return (
    <div className="min-h-screen bg-gray-900 text-white p-8">
      <div className="max-w-7xl mx-auto">
        <h1 className="text-4xl font-bold mb-4">Mediasoup Video Room</h1>
        <p className="text-green-400 mb-8">
          Status: {isConnected ? "Connected" : "Disconnected"}
        </p>{" "}
        <div>
          <h1>Peers : </h1>
          {peers.map((peer, index) => (
            <p key={index}>{peer}</p>
          ))}
        </div>
        <div className="flex gap-3 my-3">
          {!isProducing ? (
            <button
              className="bg-white px-3 rounded-md text-blue-900"
              onClick={produce}
            >
              Produce
            </button>
          ) : (
            <button
              className="bg-red px-3 rounded-md text-white"
              onClick={stopProducing}
            >
              Stop Producing
            </button>
          )}

          <button
            className="bg-white px-3 rounded-md text-blue-900"
            onClick={consume}
          >
            Consume
          </button>
        </div>
        <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 xl:grid-cols-4 gap-6">
          {/* Local Video */}
          <div className="relative bg-gray-800 rounded-xl overflow-hidden shadow-2xl">
            <video
              ref={localVideoRef}
              autoPlay
              playsInline
              muted
              className="w-full aspect-video object-cover"
            />
            <div className="absolute bottom-0 left-0 right-0 bg-gradient-to-t from-black/70 to-transparent p-4">
              <p className="text-sm font-semibold">
                You ({socket.id?.slice(0, 8)})
              </p>
            </div>
          </div>

          {/* Remote Videos */}
          {Array.from(remoteStreams.entries()).map(([peerId, stream]) => (
            <RemoteVideo
              key={peerId}
              stream={stream}
              peerId={peerId.slice(0, 8)}
            />
          ))}

          {/* Placeholder when no one else */}
          {remoteStreams.size === 0 && (
            <div className="col-span-full text-center py-20">
              <p className="text-gray-400 text-xl">
                Waiting for others to join...
              </p>
            </div>
          )}
        </div>
      </div>
    </div>
  );
}

const createDevice = async (rtp: RtpCapabilities) => {
  const device = new mediasoupClient.Device();
  console.log("New device created for you... pls wait for loading");
  await device.load({ routerRtpCapabilities: rtp });
  return device;
};

function RemoteVideo({
  stream,
  peerId,
}: {
  stream: MediaStream;
  peerId: string;
}) {
  const videoRef = useRef<HTMLVideoElement>(null);

  useEffect(() => {
    if (videoRef.current) {
      videoRef.current.srcObject = stream;
    }
  }, [stream]);

  return (
    <div className="relative bg-gray-800 rounded-xl overflow-hidden shadow-2xl ring-4 ring-purple-500/50">
      <video
        ref={videoRef}
        autoPlay
        playsInline
        className="w-full aspect-video object-cover"
      />
      <div className="absolute bottom-0 left-0 right-0 bg-gradient-to-t from-black/80 to-transparent p-4">
        <p className="text-sm font-semibold flex items-center gap-2">
          <span className="w-3 h-3 bg-green-500 rounded-full animate-pulse"></span>
          {peerId}
        </p>
      </div>
      <div className="absolute top-3 right-3 bg-purple-600 px-3 py-1 rounded-full text-xs font-bold">
        LIVE
      </div>
    </div>
  );
}
