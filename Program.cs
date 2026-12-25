namespace FileSync;

internal static class Program
{
    [STAThread]
    static void Main()
    {
        using var mutex = new System.Threading.Mutex(false, "FileSync_SingleInstance");
        bool alreadyRunning;
        try
        {
            alreadyRunning = !mutex.WaitOne(0, false);
        }
        catch (AbandonedMutexException)
        {
            // Прошлый экземпляр упал, не отпустив мьютекс — захват владения
            // и работаем дальше, а не роняем запуск.
            alreadyRunning = false;
        }
        if (alreadyRunning)
        {
            MessageBox.Show("FileSync уже запущен.", "FileSync", MessageBoxButtons.OK, MessageBoxIcon.Information);
            return;
        }

        ApplicationConfiguration.Initialize();
        Application.Run(new MainForm());
    }
}
