"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
var express_1 = require("express");
var cors_1 = require("cors");
var http_1 = require("http");
var socket_io_1 = require("socket.io");
var mediasoup_1 = require("./mediasoup/mediasoup");
var app = (0, express_1.default)();
var server = http_1.default.createServer(app);
var io = new socket_io_1.Server(server, {
    cors: { origin: "http://localhost:3000", methods: ["GET", "POST"] },
});
app.use((0, cors_1.default)());
await (0, mediasoup_1.startMediaSoupServer)();
io.on("connection", function (socket) {
    console.log("new user connected as : ", socket.id);
    socket.join("room");
    socket.to("room").emit("new-user-joined", {
        message: "".concat(socket.id, " joined the room"),
        socketId: socket.id,
    });
});
