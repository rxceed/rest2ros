import { createApi } from '../../../lib/server/api';
import { getBridge } from '../../../lib/server/ros';

const app = createApi(getBridge());

type RequestHandler = (v: { request: Request }) => Response | Promise<Response>;

export const fallback: RequestHandler = ({ request }) => app.handle(request);
