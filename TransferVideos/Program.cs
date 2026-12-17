using Azure.Messaging.ServiceBus;
using Azure.Storage.Blobs;
using System.IO;
using TransferVideos;

using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;

// Disposing the factory at exit flushes any pending log messages.
using ILoggerFactory loggerFactory = LoggerFactory.Create(builder => builder
    .SetMinimumLevel(LogLevel.Information)
    .AddSimpleConsole(options => options.TimestampFormat = "yyyy-MM-dd HH:mm:ss "));
ILogger logger = loggerFactory.CreateLogger("TransferVideos");

try
{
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

    await using ServiceBusClient _busclient = new ServiceBusClient(servicebus_connection_string);
    await using ServiceBusSender _sender = _busclient.CreateSender(queue_name);

    string[] filenames = Directory.GetFiles(strPath);
    logger.LogInformation("Found {FileCount} file(s) in {Path}", filenames.Length, strPath);

    int failed = 0;

    foreach (string filename in filenames)
    {
        bool uploaded = false;
        try
        {
            BlobClient _blob_client = _container_client.GetBlobClient(Path.GetFileName(filename));

            logger.LogInformation("Uploading {File}", filename);
            await _blob_client.UploadAsync(filename);
            uploaded = true;

            Item item = new Item();
            item.ItemName = Path.GetFileName(filename);
            item.ItemLocation = _blob_client.Uri.ToString();

            ServiceBusMessage _message = new ServiceBusMessage(item.ToString());
            _message.ContentType = "application/json";
            await _sender.SendMessageAsync(_message);

            logger.LogInformation("Uploaded {File} and sent its message to {Queue}", filename, queue_name);
        }
        catch (Exception ex)
        {
            failed++;
            if (uploaded)
            {
                logger.LogError(ex, "{File} was uploaded, but its message was NOT sent to {Queue}", filename, queue_name);
            }
            else
            {
                logger.LogError(ex, "Failed to upload {File}", filename);
            }
        }
    }

    logger.LogInformation("Finished: {Succeeded} succeeded, {Failed} failed", filenames.Length - failed, failed);
    return failed == 0 ? 0 : 1;
}
catch (Exception ex)
{
    logger.LogCritical(ex, "The transfer stopped because of an unrecoverable error");
    return 1;
}
