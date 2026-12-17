using Azure.Messaging.ServiceBus;
using Azure.Storage.Blobs;
using Azure.Storage.Blobs.Models;
using System.IO;
using System.Security.Cryptography;
using TransferVideos;

using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using Serilog;
using ILogger = Microsoft.Extensions.Logging.ILogger;

// The log folder is read before the logger exists. If appsettings.json cannot be read,
// use the default here; the main block below loads it again and logs the error.
string log_folder = "logs";
try
{
    string? configured = new ConfigurationBuilder()
        .SetBasePath(AppContext.BaseDirectory)
        .AddJsonFile("appsettings.json", optional: false)
        .Build()["log_folder"];

    if (!string.IsNullOrWhiteSpace(configured))
    {
        log_folder = configured;
    }
}
catch (Exception)
{
}

// One log file per day; the 30 most recent files are kept.
// A relative folder is placed next to the program; a full path is used as it is.
var fileLogger = new LoggerConfiguration()
    .WriteTo.File(
        Path.Combine(AppContext.BaseDirectory, log_folder, "transfer-.log"),
        rollingInterval: RollingInterval.Day,
        retainedFileCountLimit: 30)
    .CreateLogger();

// Disposing the factory at exit flushes any pending log messages.
using ILoggerFactory loggerFactory = LoggerFactory.Create(builder => builder
    .SetMinimumLevel(LogLevel.Information)
    .AddSimpleConsole(options => options.TimestampFormat = "yyyy-MM-dd HH:mm:ss ")
    .AddSerilog(fileLogger, dispose: true));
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
    string processed_folder = config["processed_folder"]
        ?? throw new InvalidOperationException("Missing setting 'processed_folder' in appsettings.json.");
    if (!int.TryParse(config["max_parallel_uploads"], out int max_parallel_uploads) || max_parallel_uploads < 1)
    {
        throw new InvalidOperationException("Setting 'max_parallel_uploads' in appsettings.json must be a number of 1 or more.");
    }

    BlobServiceClient _client = new BlobServiceClient(blob_connection_string);
    BlobContainerClient _container_client = _client.GetBlobContainerClient(container_name);

    await using ServiceBusClient _busclient = new ServiceBusClient(servicebus_connection_string);
    await using ServiceBusSender _sender = _busclient.CreateSender(queue_name);

    string[] filenames = Directory.GetFiles(strPath);
    logger.LogInformation("Found {FileCount} file(s) in {Path}", filenames.Length, strPath);

    // GetFiles does not look into subfolders, so moved files are not picked up again.
    string processedPath = Path.Combine(strPath, processed_folder);
    Directory.CreateDirectory(processedPath);

    int failed = 0;

    // The Azure clients are safe to share between parallel tasks.
    await Parallel.ForEachAsync(filenames,
        new ParallelOptions { MaxDegreeOfParallelism = max_parallel_uploads },
        async (filename, _) =>
        {
            string step = "upload";
            try
            {
                BlobClient _blob_client = _container_client.GetBlobClient(Path.GetFileName(filename));

                byte[] hash;
                await using (FileStream stream = File.OpenRead(filename))
                {
                    hash = await MD5.HashDataAsync(stream);
                }

                if (await _blob_client.ExistsAsync())
                {
                    BlobProperties properties = await _blob_client.GetPropertiesAsync();
                    if (properties.ContentHash is null || !properties.ContentHash.SequenceEqual(hash))
                    {
                        throw new InvalidOperationException(
                            "A blob with this name already exists and its content is different or cannot be verified.");
                    }

                    logger.LogWarning("{File} is already in the container, skipping the upload", filename);
                }
                else
                {
                    logger.LogInformation("Uploading {File}", filename);
                    await _blob_client.UploadAsync(filename, new BlobUploadOptions
                    {
                        HttpHeaders = new BlobHttpHeaders { ContentHash = hash },
                        // Never overwrite a blob that appeared after the check above.
                        Conditions = new BlobRequestConditions { IfNoneMatch = Azure.ETag.All }
                    });
                }

                Item item = new Item();
                item.ItemName = Path.GetFileName(filename);
                item.ItemLocation = _blob_client.Uri.ToString();

                ServiceBusMessage _message = new ServiceBusMessage(item.ToString());
                _message.ContentType = "application/json";
                step = "send";
                await _sender.SendMessageAsync(_message);

                step = "move";
                string destination = Path.Combine(processedPath, Path.GetFileName(filename));
                if (File.Exists(destination))
                {
                    destination = Path.Combine(processedPath,
                        $"{Path.GetFileNameWithoutExtension(filename)}_{DateTime.Now:yyyyMMddHHmmssfff}{Path.GetExtension(filename)}");
                }
                File.Move(filename, destination);

                logger.LogInformation("Processed {File}: message sent to {Queue}, file moved to {Destination}",
                    filename, queue_name, destination);
            }
            catch (Exception ex)
            {
                Interlocked.Increment(ref failed);
                string problem = step switch
                {
                    "upload" => "the upload failed",
                    "send" => "it was uploaded, but its message was NOT sent",
                    _ => "its message was sent, but it could NOT be moved (running again will send a duplicate)"
                };
                logger.LogError(ex, "Failed to process {File}: {Problem}", filename, problem);
            }

        });

    logger.LogInformation("Finished: {Succeeded} succeeded, {Failed} failed", filenames.Length - failed, failed);
    return failed == 0 ? 0 : 1;
}
catch (Exception ex)
{
    logger.LogCritical(ex, "The transfer stopped because of an unrecoverable error");
    return 1;
}
