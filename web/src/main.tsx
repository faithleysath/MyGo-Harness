import { render } from "preact";
import { consumeHashToken } from "./api/http.ts";
import { App } from "./shell/App.tsx";

consumeHashToken();
const root = document.getElementById("app");
if (root) render(<App />, root);
