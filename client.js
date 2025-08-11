const net = require('net');
const readline = require('readline');

const client = net.connect({ port: 8000 }, () => {
  console.log('Connected to server. Commands:');
  console.log('  sub <topic>    - Subscribe to topic');
  console.log('  unsub <topic>  - Unsubscribe from topic');
  console.log('  pub <topic> <message> - Publish message');
});

const rl = readline.createInterface({
  input: process.stdin,
  output: process.stdout,
  prompt: '> '
});

client.on('data', (data) => {
  const message = data.toString().trim();
  const [type, ...content] = message.split('|');
  
  switch(type) {
    case 'SUB_ACK':
      console.log(`Subscribed to: ${content[0]}`);
      break;
    case 'UNSUB_ACK':
      console.log(`Unsubscribed from: ${content[0]}`);
      break;
    case 'PUB_ACK':
      console.log(`Message published to: ${content[0]}`);
      break;
    case 'ERROR':
      console.error(`Error: ${content.join('|')}`);
      break;
    default:
    
      const [topic, ...msgParts] = message.split('|');
      console.log(`[${topic}] ${msgParts.join('|')}`);
  }
  
  rl.prompt();
});

rl.on('line', (line) => {
  const [command, ...args] = line.trim().split(' ');
  
  if (command === 'exit') {
    client.end();
    rl.close();
    return;
  }
  
  switch(command) {
    case 'sub':
      if (args.length < 1) {
        console.log('Usage: sub <topic>');
        break;
      }
      client.write(`SUBSCRIBE|${args[0]}\n`);
      break;
      
    case 'unsub':
      if (args.length < 1) {
        console.log('Usage: unsub <topic>');
        break;
      }
      client.write(`UNSUBSCRIBE|${args[0]}\n`);
      break;
      
    case 'pub':
      if (args.length < 2) {
        console.log('Usage: pub <topic> <message>');
        break;
      }
      const topic = args[0];
      const message = args.slice(1).join(' ');
      client.write(`PUBLISH|${topic}|${message}\n`);
      break;
      
    default:
      console.log('Unknown command. Available commands:');
      console.log('  sub <topic>    - Subscribe to topic');
      console.log('  unsub <topic>  - Unsubscribe from topic');
      console.log('  pub <topic> <message> - Publish message');
      console.log('  exit            - Disconnect');
  }
  
  rl.prompt();
});

rl.on('close', () => {
  console.log('Disconnected');
  process.exit(0);
});

client.on('end', () => {
  console.log('Disconnected from server');
  rl.close();
});

client.on('error', (err) => {
  console.error('Connection error:', err.message);
  process.exit(1);
});

rl.prompt();