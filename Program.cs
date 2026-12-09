using DevFlow.Dispatcher;
using DevFlow.Protocol;
using System;
using System.IO;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading.Tasks;

if (args.Length == 0)
{
    PrintUsage();
    return;
}

var command = args[0].ToLowerInvariant();

if (command == "dispatch")
{
    Environment.ExitCode = DispatchCli.Run(args[1..], Console.Out);
    return;
}

if (command == "protocol")
{
    Environment.ExitCode = ProtocolCli.Run(args[1..], Console.Out);
    return;
}

if (command == "init")
{
    await InitAsync();
    return;
}

if (command == "task")
{
    if (args.Length < 2)
    {
        Console.Error.WriteLine("Error: task requires a title.\n");
        PrintUsage();
        return;
    }

    var title = string.Join(' ', args.Skip(1));
    await CreateTaskAsync(title);
    return;
}

Console.Error.WriteLine($"Error: Unknown command '{command}'.\n");
PrintUsage();

static void PrintUsage()
{
    Console.WriteLine("DevFlow CLI utility");
    Console.WriteLine();
    Console.WriteLine("Usage:");
    Console.WriteLine("  devflow init");
    Console.WriteLine("  devflow task \"Task title\"");
    Console.WriteLine("  devflow protocol demo");
    Console.WriteLine("  devflow dispatch");
    Console.WriteLine("  devflow protocol validate <envelope.json> <local-owner-directory>");
    Console.WriteLine();
    Console.WriteLine("Commands:");
    Console.WriteLine("  init      Initialize the DevFlow workspace");
    Console.WriteLine("  task      Create a new AI task folder");
}

static Task InitAsync()
{
    const string agentsFile = "AGENTS.md";
    const string templatesDir = "docs/ai/_templates";

    if (!File.Exists(agentsFile))
    {
        File.WriteAllText(agentsFile, "# Agents\n\nDescribe the AI agents and workflow roles here.\n");
        Console.WriteLine($"Created {agentsFile}");
    }
    else
    {
        Console.WriteLine($"{agentsFile} already exists");
    }

    Directory.CreateDirectory(templatesDir);
    Console.WriteLine($"Created directory {templatesDir}");

    return Task.CompletedTask;
}

static Task CreateTaskAsync(string title)
{
    if (string.IsNullOrWhiteSpace(title))
    {
        Console.Error.WriteLine("Error: A task title is required.");
        return Task.CompletedTask;
    }

    var datePrefix = DateTime.UtcNow.ToString("yyyy-MM-dd");
        var slug = ToSlug(title);
    var taskDirectory = Path.Combine("docs", "ai", $"{datePrefix}-{slug}");

    if (Directory.Exists(taskDirectory))
    {
        Console.Error.WriteLine($"Error: Task directory already exists: {taskDirectory}");
        return Task.CompletedTask;
    }

    Directory.CreateDirectory(taskDirectory);

    File.WriteAllText(Path.Combine(taskDirectory, "01-goal.md"),
        $"# Goal\n\n{title}\n\nDescribe the desired outcome and success criteria for this task.\n");
    File.WriteAllText(Path.Combine(taskDirectory, "02-perplexity-prompt.md"),
        "# Perplexity Prompt\n\nWrite the prompt you would use with the Perplexity AI assistant for this task.\n");
    File.WriteAllText(Path.Combine(taskDirectory, "03-codex-task.md"),
        "# Codex Task\n\nDefine the task details, constraints, and expected deliverables for the Codex workflow.\n");
    File.WriteAllText(Path.Combine(taskDirectory, "04-review-checklist.md"),
        "# Review Checklist\n\n- [ ] Goal is clear\n- [ ] Prompt is actionable\n- [ ] Deliverables are defined\n- [ ] Notes are captured\n");
    File.WriteAllText(Path.Combine(taskDirectory, "05-notes.md"),
        "# Notes\n\nCapture research, references, and decisions here.\n");

    Console.WriteLine($"Created task directory {taskDirectory}");

    return Task.CompletedTask;
}

static string ToSlug(string title)
{
    var normalized = title.Trim().ToLowerInvariant();
    normalized = Regex.Replace(normalized, "[^a-z0-9]+", "-");
    normalized = Regex.Replace(normalized, "-+", "-");
    return normalized.Trim('-');
}
