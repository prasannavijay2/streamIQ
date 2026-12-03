import { Link } from "react-router-dom";

export default function NotFoundPage() {
  return (
    <div className="flex min-h-[60vh] flex-col items-center justify-center text-center">
      <h2 className="text-3xl font-bold">404</h2>
      <p className="mt-2 text-sm text-slate-500 dark:text-slate-400">
        The requested StreamIQ page does not exist.
      </p>
      <Link
        to="/"
        className="mt-4 rounded-lg bg-indigo-600 px-4 py-2 text-sm font-medium text-white hover:bg-indigo-500"
      >
        Back to Overview
      </Link>
    </div>
  );
}
