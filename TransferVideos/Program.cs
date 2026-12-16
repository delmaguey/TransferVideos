using Azure.Messaging.ServiceBus;
using Azure.Storage.Blobs;
using System.IO;
using TransferVideos;

using Microsoft.Extensions.Configuration;

IConfiguration config = new ConfigurationBuilder()
    .SetBasePath(AppContext.BaseDirectory)
    .AddJsonFile("appsettings.json", optional: false)
    .AddUserSecrets<Item>()
    .Build();

string blob_connection_string = config["blob_connection_string"]
    ?? throw new InvalidOperationException("Missing user secret 'blob_connection_string'.");
string servicebus_connection_string = config["servicebus_connection_string"]
    ?? throw new InvalidOperationException("Missing user secret 'servicebus_connection_string'.");

string container_name = config["container_name"]
    ?? throw new InvalidOperationException("Missing setting 'container_name' in appsettings.json.");
string strPath = config["strPath"]
    ?? throw new InvalidOperationException("Missing setting 'strPath' in appsettings.json.");
string queue_name = config["queue_name"]
    ?? throw new InvalidOperationException("Missing setting 'queue_name' in appsettings.json.");

BlobServiceClient _client = new BlobServiceClient(blob_connection_string);
BlobContainerClient _container_client = _client.GetBlobContainerClient(container_name);

ServiceBusClient _busclient = new ServiceBusClient(servicebus_connection_string);
ServiceBusSender _sender = _busclient.CreateSender(queue_name);


string[] filenames = Directory.GetFiles(strPath);

foreach (string filename in filenames)
{
 
    BlobClient _blob_client = _container_client.GetBlobClient(Path.GetFileName(filename));
    await _blob_client.UploadAsync(filename);

    Item item = new Item();
    item.ItemName = Path.GetFileName(filename);
    item.ItemLocation = _blob_client.Uri.ToString();

    ServiceBusMessage _message = new ServiceBusMessage(item.ToString());
    _message.ContentType = "application/json";
    await _sender.SendMessageAsync(_message);

    Console.WriteLine($"Uploaded blob {filename}");
}


