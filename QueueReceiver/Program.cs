using System.Threading.Tasks;
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.Configuration;

//Carregar configurações do appsettings.json
var configuration = new ConfigurationBuilder()
	.SetBasePath(AppContext.BaseDirectory)
	.AddJsonFile("appsettings.json", optional: false, reloadOnChange: true)
	.Build();

string connectionString = configuration["serviceBus:ConnectionString"];
string queueName = configuration["serviceBus:QueueName"];

//o client que possui a conexão e pode ser usado para criar remetentes e destinatarios
ServiceBusClient client;

//o processador que lê e processa as mensagens da fila
ServiceBusProcessor processor;



//Criando um objeto ServiceBusClient:

//a) Definindo o tipo de transporte como AmqpWebSockets para que o ServiceBusClient use a porta 443.
var clientOptions = new ServiceBusClientOptions()
{
	TransportType = ServiceBusTransportType.AmqpWebSockets
};

// b) Instanciando o objeto  ServiceBusClient usando a cadeia de conexão.
client = new ServiceBusClient(connectionString,clientOptions);

// c) Criando um processador que podemos usar para processar as mensagens, aqui passa a fila como parametro
processor = client.CreateProcessor(queueName, new ServiceBusProcessorOptions());


try
{
	//Adicionando o manipulador para processar as mensagens
	processor.ProcessMessageAsync += MessageHandler;

	//Adicionando um manipulador para processar quaisquer erros
	processor.ProcessErrorAsync += ErrorHandler;

	//Iniciando o processamento
	await processor.StartProcessingAsync();

	Console.WriteLine("Aguarde um minuto e pressione qualquer tecla para finalizar o processamento.");
	Console.ReadKey();

	//parando o processamento
	Console.WriteLine("\nParando o receptor.");
	await processor.StopProcessingAsync();
	Console.WriteLine("Parou de receber mensagens.");
}
finally
{
	//Chamar DisposeAsync em tipos de cliente é necessário para garantir que os recursos
	//de rede e outros objetos não gerenciados sejam limpos adequadamente.
	await processor.DisposeAsync();
	await client.DisposeAsync();

}


//tratando as mensagens recebidas
async Task MessageHandler(ProcessMessageEventArgs args)
{
	string body = args.Message.Body.ToString();
	Console.WriteLine($"Mensagem Recebida: {body}");

	// Mensagem completa. A mensagem é excluída da fila.
	await args.CompleteMessageAsync(args.Message);
}

// Lidando com quaisquer erros ao receber as mensagens
Task ErrorHandler(ProcessErrorEventArgs args)
{
	Console.WriteLine(args.Exception.ToString());
	return Task.CompletedTask;
}