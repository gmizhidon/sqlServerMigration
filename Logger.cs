using System;
using System.Collections.Generic;
using System.Text;

namespace sqlServerMigration
{
    internal class Logger
    {
        private readonly object _lock = new();
        private readonly StreamWriter _writer;

        public Logger(string file)
        {
            _writer = new StreamWriter(file, true)
            {
                AutoFlush = true
            };
        }

        public void Write(string text)
        {
            lock (_lock)
            {
                var line = $"{DateTime.Now:yyyy-MM-dd HH:mm:ss} {text}";

                //Console.WriteLine(line);
                _writer.WriteLine(line);
            }
        }

        public void Dispose()
        {
            _writer.Dispose();
        }
    }
}
