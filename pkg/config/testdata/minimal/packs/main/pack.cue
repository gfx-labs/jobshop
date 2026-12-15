package main

#Pack: {
    let V = vars
    path: "packs/main"
    prefix: *"" | string
    vars: {
        agent: string
        checkout: string
        sessions: *1 | int & >=0
    }
    pools: work: {
        agent: V.agent
        repo: V.checkout
        ref: "origin/main"
        max_sessions: V.sessions
        prompt_file: "prompts/work.md"
    }
    workflows: change: {
        vars: ["task"]
        steps: [{
            id: "implement"
            pool: "work"
            title: "Implement: {{.task}}"
            prompt: "Make this change on a new branch and push it: {{.task}}. Close when pushed."
        }, {
            id: "review"
            pool: "work"
            title: "Review: {{.task}}"
            prompt: "Review the branch pushed for: {{.task}}. Close done if it is right, failed if not."
        }]
    }
}
