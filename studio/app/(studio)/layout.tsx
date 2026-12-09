import pkg from "@/package.json";
import { Sidebar } from "@/components/Sidebar";
import { requireUser } from "@/lib/auth/session";
import { signOutAction } from "@/app/login/actions";

export const dynamic = "force-dynamic";

export default async function StudioLayout({ children }: { children: React.ReactNode }) {
  const user = await requireUser();
  return (
    <div className="shell">
      <Sidebar email={user.email} release={pkg.version} signOut={signOutAction} />
      <main className="main">{children}</main>
    </div>
  );
}
