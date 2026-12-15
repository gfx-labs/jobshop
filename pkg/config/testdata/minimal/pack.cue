package city

import mainpack "jobshop.example/minimal/packs/main"

default_project: "js"
projects: js: {}
agents: jcode: {command: "jcode", args: ["acp"]}
packs: main: mainpack.#Pack & {
    prefix: ""
    vars: {agent: "jcode", checkout: "/srv/widget"}
}
