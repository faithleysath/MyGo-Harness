import {render} from "preact";
import {takeTicket} from "./api";
import {App} from "./shell/App";

render(<App ticket={takeTicket()}/>,document.querySelector("#app")!);
