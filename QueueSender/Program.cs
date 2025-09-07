using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.Configuration;

//Carregar configurações do appsettings.json
var configuration = new ConfigurationBuilder()
	.SetBasePath(AppContext.BaseDirectory)
	.AddJsonFile("appsettings.json", optional: false, reloadOnChange: true)
	.Build();

string connectionString = configuration["serviceBus:ConnectionString"];
string queueName = configuration["ServiceBus:QueueName"];

//o cliente que possui a conexão e pode ser usado para criar remetentes e destinatários
ServiceBusClient client;

//o remetente usado para publicar mensagens na fila
ServiceBusSender sender;

//número de mensagens a serem enviadas para a fila
const int numOfMessages = 3;

//O Service Bus Client pode ser armazenado em cache e usado como singleton durante toda a vida útil
//do aplicativo, o que é uma prática recomendada quando as mensagens são publicadas ou lidas regularmente

//defina o tipo de transporte como AmqpWebSockets para que o ServiceBusClient use a
//porta 443.
//Se você usar o AmqpTcp padrão, precisará garantir que a porta 5671 esteja aberta no seu firewall


var clientOptions = new ServiceBusClientOptions()
{
	TransportType = ServiceBusTransportType.AmqpWebSockets
};

client = new ServiceBusClient(connectionString, clientOptions);
sender = client.CreateSender(queueName);

//criando lote
using ServiceBusMessageBatch messageBatch = await sender.CreateMessageBatchAsync();

for(int i = 0; i <= numOfMessages; i++)
{
	//tentando adicionar mensagens ao lote
	if(!messageBatch.TryAddMessage(new ServiceBusMessage($"Message {i}")))
	{
		//Se for muito grande para o lote:
		throw new Exception($"A mensagem {1} é muito grande para caber no lote");
	}
}

try
{
	//Usando o client para enviar o lote de mensagens para a fila do Service Bus
	await sender.SendMessagesAsync(messageBatch);
	Console.WriteLine($"A lot de {numOfMessages} mensagens foram enviadas para a fila.");
}
finally
{
	//Chamar DisposeAsync em tipos de client é necessário para garantir que os recursos de rede
	//E outros objetos não gerenciados sejam limpos adequadamente.
	await sender.DisposeAsync();
	await client.DisposeAsync();
}

Console.WriteLine("Pressione qualquer tecla para terminar a aplicação");
Console.ReadKey();