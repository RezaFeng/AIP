import { memo } from "react";
import { Button, Dropdown, Empty, Input, Pagination, Skeleton, Tabs } from "antd";
import { Archive, ArchiveRestore, Ellipsis, Pencil, Plus, Search, Trash2 } from "lucide-react";
import type { AgentSession } from "@/lib/api";
import { serverTime } from "@/lib/chat-format";

export type ConversationRailProps = {
  sessions: AgentSession[];
  total: number;
  page: number;
  pageSize: number;
  loading: boolean;
  archived: boolean;
  search: string;
  activeSessionId?: string;
  creating: boolean;
  onSearchChange: (value: string) => void;
  onArchivedChange: (archived: boolean) => void;
  onPageChange: (page: number) => void;
  onSelectSession: (session: AgentSession) => void;
  onCreate: () => void;
  onRenameSession: (session: AgentSession) => void;
  onToggleArchive: (session: AgentSession) => void;
  onDeleteSession: (session: AgentSession) => void;
};

function shortDate(value: string): string {
  const ts = serverTime(value);
  if (!Number.isFinite(ts)) return "";
  const date = new Date(ts);
  const now = new Date();
  if (date.toDateString() === now.toDateString()) {
    return date.toLocaleTimeString("zh-CN", { hour: "2-digit", minute: "2-digit" });
  }
  return date.toLocaleDateString("zh-CN", { month: "2-digit", day: "2-digit" });
}

const ConversationRail = memo(function ConversationRail({
  sessions,
  total,
  page,
  pageSize,
  loading,
  archived,
  search,
  activeSessionId,
  creating,
  onSearchChange,
  onArchivedChange,
  onPageChange,
  onSelectSession,
  onCreate,
  onRenameSession,
  onToggleArchive,
  onDeleteSession,
}: ConversationRailProps) {
  return (
    <div className="sessions-rail-inner">
      <div className="sessions-rail-top">
        <div className="sessions-new-actions">
          <Button
            type="primary"
            icon={<Plus size={16} />}
            loading={creating}
            onClick={onCreate}
            style={{ flex: 1 }}
          >
            新建对话
          </Button>
        </div>
        <Input
          allowClear
          value={search}
          placeholder="搜索对话标题"
          prefix={<Search size={14} />}
          onChange={(event) => onSearchChange(event.target.value)}
        />
        <Tabs
          size="small"
          activeKey={archived ? "archived" : "active"}
          items={[
            { key: "active", label: "进行中" },
            { key: "archived", label: "已归档" },
          ]}
          onChange={(key) => onArchivedChange(key === "archived")}
        />
      </div>
      <div className="sessions-rail-list">
        {loading && !sessions.length ? (
          <Skeleton active paragraph={{ rows: 5 }} />
        ) : !sessions.length ? (
          <Empty
            image={Empty.PRESENTED_IMAGE_SIMPLE}
            description={search ? "未找到匹配的对话" : archived ? "暂无已归档对话" : "还没有对话，点击上方新建"}
          />
        ) : (
          <ul className="sessions-list" aria-label="对话列表">
            {sessions.map((item) => {
              const selected = item.id === activeSessionId;
              const updatedLabel = shortDate(item.update_time);
              return (
                <li key={item.id} className={selected ? "sessions-list-item is-active" : "sessions-list-item"}>
                  <button
                    type="button"
                    className="sessions-list-button"
                    aria-current={selected ? "page" : undefined}
                    onClick={() => onSelectSession(item)}
                  >
                    <strong title={item.title}>{item.title}</strong>
                    {updatedLabel && <span className="sessions-item-meta">{updatedLabel}</span>}
                  </button>
                  <Dropdown
                    trigger={["click"]}
                    menu={{
                      items: [
                        {
                          key: "rename",
                          icon: <Pencil size={14} />,
                          label: "重命名",
                          onClick: () => onRenameSession(item),
                        },
                        {
                          key: "archive",
                          icon: item.archived ? <ArchiveRestore size={14} /> : <Archive size={14} />,
                          label: item.archived ? "取消归档" : "归档",
                          onClick: () => onToggleArchive(item),
                        },
                        {
                          key: "delete",
                          icon: <Trash2 size={14} />,
                          label: "删除",
                          danger: true,
                          onClick: () => onDeleteSession(item),
                        },
                      ],
                    }}
                  >
                    <Button
                      type="text"
                      size="small"
                      className="sessions-list-more"
                      icon={<Ellipsis size={15} />}
                      aria-label={`更多操作：${item.title}`}
                    />
                  </Dropdown>
                </li>
              );
            })}
          </ul>
        )}
      </div>
      {total > pageSize && (
        <div className="sessions-rail-pager">
          <Pagination
            size="small"
            simple
            current={page}
            total={total}
            pageSize={pageSize}
            showSizeChanger={false}
            onChange={onPageChange}
          />
        </div>
      )}
    </div>
  );
});

export default ConversationRail;
