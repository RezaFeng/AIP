import { memo } from "react";
import { Button, Dropdown, Empty, Input, Pagination, Skeleton, Tabs, Tag, Tooltip } from "antd";
import { Archive, ArchiveRestore, Bot, Ellipsis, Pencil, Plus, Search, Sparkles, Trash2 } from "lucide-react";
import type { AgentSession, ChatAgentOption } from "@/lib/api";

export type ConversationRailProps = {
  sessions: AgentSession[];
  total: number;
  page: number;
  pageSize: number;
  loading: boolean;
  archived: boolean;
  search: string;
  activeSessionId?: string;
  agents: ChatAgentOption[];
  creating: boolean;
  onSearchChange: (value: string) => void;
  onArchivedChange: (archived: boolean) => void;
  onPageChange: (page: number) => void;
  onSelectSession: (session: AgentSession) => void;
  onCreateGeneral: () => void;
  onCreateWithAgent: (agentId: number) => void;
  onRenameSession: (session: AgentSession) => void;
  onToggleArchive: (session: AgentSession) => void;
  onDeleteSession: (session: AgentSession) => void;
};

const ConversationRail = memo(function ConversationRail({
  sessions,
  total,
  page,
  pageSize,
  loading,
  archived,
  search,
  activeSessionId,
  agents,
  creating,
  onSearchChange,
  onArchivedChange,
  onPageChange,
  onSelectSession,
  onCreateGeneral,
  onCreateWithAgent,
  onRenameSession,
  onToggleArchive,
  onDeleteSession,
}: ConversationRailProps) {
  const selectableAgents = agents.filter((item) => item.enabled);

  return (
    <div className="sessions-rail-inner">
      <div className="sessions-rail-top">
        <div className="sessions-new-actions">
          <Button
            type="primary"
            icon={<Plus size={16} />}
            loading={creating}
            onClick={onCreateGeneral}
            style={{ flex: 1 }}
          >
            新建对话
          </Button>
          {selectableAgents.length > 0 && (
            <Dropdown
              trigger={["click"]}
              menu={{
                items: selectableAgents.map((agent) => ({
                  key: String(agent.id),
                  icon: <Bot size={14} />,
                  label: agent.name,
                  disabled: !agent.selectable,
                  onClick: () => onCreateWithAgent(agent.id),
                })),
              }}
            >
              <Tooltip title="选择专职 Agent 新建对话">
                <Button icon={<Bot size={16} />} aria-label="选择 Agent 新建对话" disabled={creating} />
              </Tooltip>
            </Dropdown>
          )}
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
              return (
                <li key={item.id} className={selected ? "sessions-list-item is-active" : "sessions-list-item"}>
                  <button
                    type="button"
                    className="sessions-list-button"
                    aria-current={selected ? "page" : undefined}
                    onClick={() => onSelectSession(item)}
                  >
                    <strong title={item.title}>{item.title}</strong>
                    <div className="sessions-item-meta">
                      {item.agent_id != null ? (
                        <Tag icon={<Bot size={11} />} style={{ marginInlineEnd: 0 }}>
                          {item.agent_name || `Agent #${item.agent_id}`}
                        </Tag>
                      ) : (
                        <Tag icon={<Sparkles size={11} />} style={{ marginInlineEnd: 0 }}>
                          通用对话
                        </Tag>
                      )}
                    </div>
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
