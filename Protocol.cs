using System.Text.Json;

namespace FileSync;

/// <summary>
/// Запись одного файла в манифесте папки.
/// Hash — отпечаток содержимого для поиска переименований:
/// полный SHA-256 для файлов до 4 МБ, для больших — "P:" + SHA-256
/// от размера и первых/последних 1 МБ. Пустая строка — файл непрочитан.
/// </summary>
public sealed record FileEntry(string Path, long Size, DateTime LastWriteUtc, string Hash);

/// <summary>
/// Папка синхронизации в объявлениях сети: уникальный ID (одинаковый на
/// всех компьютерах, даже если путь разный — C:\Work на одном и D:\MyWork
/// на другом) и человекочитаемое имя.
/// </summary>
public sealed record FolderInfo(string Id, string Name);

/// <summary>Приветствие при установке TCP-соединения для синхронизации одной папки.</summary>
public sealed record Hello(string MachineId, string MachineName, string FolderId, string FolderName, FileEntry[] Files);

/// <summary>Команда переименования: у получателя перенести From в To.</summary>
public sealed record Rename(string From, string To);

/// <summary>План действий стороны: какие файлы прислать, какие удалить и какие переименовать у получателя.</summary>
public sealed record Plan(string[] Files, string[] Deletes, Rename[] Renames);

/// <summary>Готовность принимать файлы.</summary>
public sealed record Ready;

/// <summary>Метаданные передаваемого файла: размер и отпечаток содержимого.
/// Получатель сверяет отпечаток уже записанных байтов — иначе обрыв или
/// порча в теле файла остались бы незаметными.</summary>
public sealed record SizeMeta(long Size, string Hash);

/// <summary>Событие discovery по UDP (broadcast-запрос/ответ).</summary>
public sealed record DiscoveryMessage(string Kind, string MachineId, string MachineName, int Port, FolderInfo[] Folders);

/// <summary>Length-prefixed JSON поверх потока (4 байта длины + UTF-8 JSON).</summary>
public static class Framing
{
    private static readonly JsonSerializerOptions Options = new();

    /// <summary>Максимум в одном фрейме. Манифест папки на сотни тысяч файлов
    /// легко переваливает за 16 МБ, поэтому потолок поднят до 64 МБ.</summary>
    public const int MaxFrameBytes = 64 * 1024 * 1024;

    public static async Task WriteJsonAsync(Stream stream, object obj, CancellationToken ct = default)
    {
        byte[] payload = JsonSerializer.SerializeToUtf8Bytes(obj, Options);
        if (payload.Length > MaxFrameBytes)
            throw new InvalidOperationException(
                $"Сообщение слишком большое для отправки: {payload.Length} байт (лимит {MaxFrameBytes}).");
        byte[] header = new byte[4];
        BitConverter.TryWriteBytes(header.AsSpan(), payload.Length);
        await stream.WriteAsync(header, ct).ConfigureAwait(false);
        await stream.WriteAsync(payload, ct).ConfigureAwait(false);
        await stream.FlushAsync(ct).ConfigureAwait(false);
    }

    public static async Task<T?> ReadJsonAsync<T>(Stream stream, CancellationToken ct = default) where T : class
    {
        byte[] header = new byte[4];
        await ReadExactAsync(stream, header, ct).ConfigureAwait(false);
        int length = BitConverter.ToInt32(header);
        if (length is < 0 or > MaxFrameBytes)
            throw new InvalidDataException($"Некорректная длина сообщения: {length}");
        byte[] payload = new byte[length];
        await ReadExactAsync(stream, payload, ct).ConfigureAwait(false);
        return JsonSerializer.Deserialize<T>(payload, Options);
    }

    public static async Task ReadExactAsync(Stream stream, byte[] buffer, CancellationToken ct = default)
    {
        int total = 0;
        while (total < buffer.Length)
        {
            int read = await stream.ReadAsync(buffer.AsMemory(total, buffer.Length - total), ct).ConfigureAwait(false);
            if (read == 0) throw new EndOfStreamException();
            total += read;
        }
    }
}
