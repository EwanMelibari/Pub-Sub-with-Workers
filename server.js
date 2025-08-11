const net = require('net');
const { Worker, isMainThread, parentPort, workerData } = require('worker_threads');
const { createHash } = require('crypto');

if (isMainThread) {

  const server = net.createServer();
  const workers = [];
  const clientWorkers = new Map();
  const topicSubscriptions = new Map();
  let workerIndex = 0;

  const numCPUs = require('os').cpus().length;
  console.log(`Starting ${numCPUs} worker threads`);

 
  for (let i = 0; i < numCPUs; i++) {
    const worker = new Worker(__filename, {
      workerData: { workerId: i }
    });
    
    worker.on('message', (msg) => {
      switch (msg.type) {
        case 'subscribe':
          if (!topicSubscriptions.has(msg.topic)) {
            topicSubscriptions.set(msg.topic, new Set());
          }
          topicSubscriptions.get(msg.topic).add(msg.clientId);
          break;
          
        case 'unsubscribe':
          if (topicSubscriptions.has(msg.topic)) {
            topicSubscriptions.get(msg.topic).delete(msg.clientId);
          }
          break;
          
        case 'publish':
          const subscribers = topicSubscriptions.get(msg.topic) || new Set();
          subscribers.forEach(clientId => {
            const workerForClient = clientWorkers.get(clientId);
            if (workerForClient) {
              workerForClient.postMessage({
                type: 'send',
                clientId: clientId,
                message: `${msg.topic}|${msg.message}\n`
              });
            }
          });
          break;
      }
    });
    
    workers.push(worker);
  }

  server.on('connection', (socket) => {
    const clientId = createHash('sha256').update(socket.remoteAddress + socket.remotePort).digest('hex').substring(0, 8);
    console.log(`[MAIN] Client connected: ${clientId}`);


    const worker = workers[workerIndex];
    workerIndex = (workerIndex + 1) % workers.length;
    

    worker.postMessage({
      type: 'newClient',
      socket: socket,
      clientId: clientId
    }, [socket]);


    clientWorkers.set(clientId, worker);

    socket.on('close', () => {
      console.log(`[MAIN] Client disconnected: ${clientId}`);
      clientWorkers.delete(clientId);
      topicSubscriptions.forEach((subscribers, topic) => {
        subscribers.delete(clientId);
      });
    });
  });

  server.listen(8000, () => {
    console.log('[MAIN] Server running at 127.0.0.1:8000');
  });

} else {

  const clients = new Map();

  parentPort.on('message', async (msg) => {
    switch (msg.type) {
      case 'newClient':
        handleNewClient(msg.socket, msg.clientId);
        break;
        
      case 'send':
        const socket = clients.get(msg.clientId);
        if (socket && socket.writable) {
          socket.write(msg.message);
        }
        break;
    }
  });

  function handleNewClient(socket, clientId) {
    clients.set(clientId, socket);
    console.log(`[WORKER ${workerData.workerId}] Handling client: ${clientId}`);

    socket.on('data', (data) => {
      try {
        const message = data.toString().trim();
        const [command, topic, ...content] = message.split('|');
        const messageContent = content.join('|');

        switch (command) {
          case 'SUBSCRIBE':
            parentPort.postMessage({
              type: 'subscribe',
              topic: topic,
              clientId: clientId
            });
            socket.write(`SUB_ACK|${topic}\n`);
            break;
            
          case 'UNSUBSCRIBE':
            parentPort.postMessage({
              type: 'unsubscribe',
              topic: topic,
              clientId: clientId
            });
            socket.write(`UNSUB_ACK|${topic}\n`);
            break;
            
          case 'PUBLISH':
            parentPort.postMessage({
              type: 'publish',
              topic: topic,
              message: messageContent
            });
            socket.write(`PUB_ACK|${topic}\n`);
            break;
        }
      } catch (error) {
        console.error(`[WORKER ${workerData.workerId}] Error processing data:`, error);
        socket.write(`ERROR|Invalid command format\n`);
      }
    });

    socket.on('close', () => {
      clients.delete(clientId);
      console.log(`[WORKER ${workerData.workerId}] Client disconnected: ${clientId}`);
    });

    socket.on('error', (err) => {
      console.error(`[WORKER ${workerData.workerId}] Socket error:`, err.message);
    });
  }
}