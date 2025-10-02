using System;
using System.Data.SqlClient;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.SqlServer.XEvent.XELite;

namespace XE_DeleteLogger
{
    class Program
    {
        static async Task Main(string[] args)
        {
            string connStr = @"Server=DESKTOP-36D1SU6\SQL2022;Database=master;Trusted_Connection=True;TrustServerCertificate=True;";
            string sessionName = "TrackDeletes";

            using (SqlConnection conn = new SqlConnection(connStr))
            {
                conn.Open();

                string dropSql = $@"
IF EXISTS (SELECT * FROM sys.server_event_sessions WHERE name = '{sessionName}')
BEGIN
    ALTER EVENT SESSION [{sessionName}] ON SERVER STATE = STOP;
    DROP EVENT SESSION [{sessionName}] ON SERVER;
END;";
                new SqlCommand(dropSql, conn).ExecuteNonQuery();

                // Yeniden oluştur
                string createSql = $@"
CREATE EVENT SESSION [{sessionName}] ON SERVER
ADD EVENT sqlserver.sql_statement_completed
(
    ACTION (sqlserver.sql_text, sqlserver.session_id, sqlserver.username, sqlserver.database_id)
    WHERE (sqlserver.sql_text LIKE 'DELETE%')
)
ADD TARGET package0.ring_buffer;
ALTER EVENT SESSION [{sessionName}] ON SERVER STATE = START;";
                new SqlCommand(createSql, conn).ExecuteNonQuery();
            }

            Console.WriteLine("Event Session silinip yeniden oluşturuldu ve başlatıldı.\n");
            Console.WriteLine("Canlı yakalanan DELETE sorguları:\n");

            var cts = new CancellationTokenSource();
            var liveReader = new XELiveEventStreamer(connStr, sessionName);

            await liveReader.ReadEventStream(
                xe =>
                {
                    Console.WriteLine($"Event: {xe.Name}");
                    Console.WriteLine($"Time: {xe.Timestamp}");

                    if (xe.Actions.ContainsKey("database_id"))
                    {
                        int dbId = Convert.ToInt32(xe.Actions["database_id"]);
                        string dbName = GetDatabaseName(connStr, dbId);
                        Console.WriteLine($"Database: {dbName}");
                    }

                    if (xe.Fields.ContainsKey("statement"))
                        Console.WriteLine($"SQL: {xe.Fields["statement"]}");

                    if (xe.Actions.ContainsKey("sql_text"))
                        Console.WriteLine($"SQL (Action): {xe.Actions["sql_text"]}");

                    if (xe.Actions.ContainsKey("username"))
                        Console.WriteLine($"User: {xe.Actions["username"]}");

                    if (xe.Fields.ContainsKey("row_count"))
                        Console.WriteLine($"Etkilenen Satır: {xe.Fields["row_count"]}");

                    Console.WriteLine(new string('-', 40));

                    return Task.CompletedTask;                },
                cts.Token
            );
        }

        private static string GetDatabaseName(string connStr, int dbId)
        {
            using (SqlConnection conn = new SqlConnection(connStr))
            {
                conn.Open();
                using (SqlCommand cmd = new SqlCommand("SELECT name FROM sys.databases WHERE database_id = @dbid", conn))
                {
                    cmd.Parameters.AddWithValue("@dbid", dbId);
                    var result = cmd.ExecuteScalar();
                    return result?.ToString() ?? $"Unknown({dbId})";
                }
            }
        }
    }
}
