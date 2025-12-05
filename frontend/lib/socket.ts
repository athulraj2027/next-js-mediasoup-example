import { io } from "socket.io-client";

export const socket = io("http://localhost:3001", {
  auth: {
    token: "your-secret-dev-token-123",
  },
});
