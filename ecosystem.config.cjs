module.exports = {
    apps: [
        {
            name: "g448-status-agent",
            script: "machine_status_agent.py",
            cwd: "C:\\pc_G448\\status_agent",
            interpreter: "python",
            interpreter_args: "-u",
            args: "--config C:\\pc_G448\\status_agent\\config.json",
            windowsHide: true,
            autorestart: true,
            watch: false,
            min_uptime: "10s",
            max_restarts: 10,
            restart_delay: 5000,
            env: {
                PYTHONUNBUFFERED: "1",
            },
        },
    ],
};
