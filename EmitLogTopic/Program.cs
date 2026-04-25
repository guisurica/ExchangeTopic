using RabbitMQ.Client;
using System.Text;

var factory = new ConnectionFactory() 
{ 
    HostName = "localhost",
    UserName = "admin",
    Password = "admin"
};

using var connection = await factory.CreateConnectionAsync();
using var channel = await connection.CreateChannelAsync();

// declara uma exchange do tipo "topic".
// Essa exchange trabalha com a seguinte regra
// * (asterisco) substitui exatamente uma palavra
// # (cerquilha) substitui zero ou mais palavras
// Dessa forma podemos criar regras de roteamento mais flexisiveis:
// "kern.*" irá receber mensagens com as chaves de roteamento "kern.critical", "kern.info", etc
// "*.critical" irá receber mensagens com as chaves de roteamento "kern.critical", "auth.critical", etc
// "kern.#" irá receber mensagens com as chaves de roteamento "kern.critical", "kern.info", "kern.critical.high", etc

// Podemos criar inúmeras filas que nos ajudam a filtrar o que realmente queremos receber

// O restante do código se parece muito com a implementação do Direct Logs. 
await channel.ExchangeDeclareAsync(exchange: "topic_logs", type: ExchangeType.Topic);

var routingKey = (args.Length > 0) ? args[0] : "anonymous.info";
var message = (args.Length > 1) ? string.Join(" ", args.Skip(1).ToArray()) : "Hello World!";

var body = Encoding.UTF8.GetBytes(message);
await channel.BasicPublishAsync(exchange: "topic_logs", routingKey: routingKey, body: body);

Console.WriteLine($" [x] Sent '{routingKey}':'{message}'");