import { useQuery } from "@tanstack/react-query";
import { useController, type Control } from "react-hook-form";
import { useI18n } from "../../i18n";

import { listSubscriptions } from "../subscriptions/api";
import type { PlatformFormValues } from "./formModel";

async function loadSources() {
  const sources = [];
  const limit = 100;
  for (let offset = 0; ; offset += limit) {
    const page = await listSubscriptions({ limit, offset });
    for (const { id, name, enabled, default_routing_disabled } of page.items) {
      sources.push({ id, name, enabled, default_routing_disabled });
    }
    if (page.items.length < limit || sources.length >= page.total) return sources;
  }
}

export function PlatformSubscriptionPicker({ control }: { control: Control<PlatformFormValues> }) {
  const { t } = useI18n();
  const { field } = useController({ control, name: "subscription_ids" });
  const { data, isPending, isError, refetch } = useQuery({
    queryKey: ["subscriptions", "platform-source-options"],
    queryFn: loadSources,
  });
  const selected = new Set(field.value);
  // Keep references to deleted subscriptions until explicitly deselected.
  // Silently dropping the final ID would widen the group to every source.
  const missing = field.value.filter((id) => !data?.some((source) => source.id === id));

  function toggle(id: string, checked: boolean) {
    field.onChange(checked ? [...field.value, id] : field.value.filter((item) => item !== id));
  }

  return (
    <fieldset className="field-group" style={{ border: 0, padding: 0, margin: 0, minWidth: 0 }}>
      <legend className="field-label">{t("分组订阅源（可选）")}</legend>
      <p className="muted" style={{ fontSize: 12 }}>
        {t("不勾选时使用所有允许默认路由的订阅。勾选后仅使用所选的已启用订阅，改名不影响分组。")}
      </p>
      {isPending ? (
        <span className="muted">{t("正在加载订阅源…")}</span>
      ) : isError ? (
        <button type="button" onClick={() => void refetch()}>{t("订阅源加载失败，点击重试")}</button>
      ) : (
        <div style={{ maxHeight: 168, overflowY: "auto", display: "grid", gap: 6 }}>
          {data.length === 0 && <span className="muted">{t("暂无订阅源")}</span>}
          {data.map(({ id, name, enabled, default_routing_disabled }) => (
            <label key={id} title={id} style={{ overflowWrap: "anywhere" }}>
              <input
                type="checkbox"
                checked={selected.has(id)}
                onChange={(event) => toggle(id, event.target.checked)}
              />{" "}
              {name} {!enabled ? t("（已停用）") : default_routing_disabled ? t("（已关闭默认路由）") : null}
            </label>
          ))}
          {missing.map((id) => (
            <label key={id} style={{ overflowWrap: "anywhere" }}>
              <input type="checkbox" checked onChange={() => toggle(id, false)} />{" "}
              {t("订阅源不存在")}：{id}
            </label>
          ))}
        </div>
      )}
    </fieldset>
  );
}
