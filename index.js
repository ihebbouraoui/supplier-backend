import express from "express";
import { runAgentStreaming } from "./agentService/search.js";

const app = express();
app.use(express.json());

app.use((req, res, next) => {
  res.header("Access-Control-Allow-Origin", "*");
  res.header("Access-Control-Allow-Headers", "Origin, X-Requested-With, Content-Type, Accept");
  next();
});

app.get("/api/search-stream", async (req, res) => {
  const { product, zone } = req.query;

  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.setHeader('X-Accel-Buffering', 'no');

  try {
    const stream = runAgentStreaming(zone, product);

    for await (const update of stream) {
      res.write(`data: ${JSON.stringify(update)}\n\n`);
      
      if (update.error) break;
    }
  } catch (error) {
    res.write(`data: ${JSON.stringify({ error: "Connection interupted" })}\n\n`);
  } finally {
    res.end();
  }
});

const PORT = 3000;
app.listen(PORT, () => console.log(`✅ Server running on http://localhost:${PORT}`));
